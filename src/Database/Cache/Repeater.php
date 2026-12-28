<?php

namespace Utopia\Database\Cache;

use Closure;
use Swoole\Coroutine;
use Throwable;
use Utopia\Console;

/**
 * Purges again what could not be purged after a write was stored, so a cache that recovers stops serving the copies
 * from before the write. One coroutine a process tries once a second until the cache answers. A document that waited
 * too long, or found too many waiting, is given up for its whole collection, which is one entry however many documents
 * it stands for. Outside a coroutine nothing can run later, and a process that ends loses what it still holds.
 */
final class Repeater
{
    private const float INTERVAL = 1.0;

    private const int PATIENCE = 600;

    private const int LIMIT = 4096;

    /** @var array<string, Unpurged> by document key */
    private static array $documents = [];

    /** @var array<string, Unpurged> by collection key */
    private static array $collections = [];

    private static bool $running = false;

    public static function add(Unpurged $unpurged): void
    {
        if (! \extension_loaded('swoole') || Coroutine::getCid() < 0) {
            return;
        }

        if (\count(self::$documents) >= self::LIMIT && $unpurged->definition !== '') {
            self::$collections[\strtolower($unpurged->collection)] = $unpurged;
        } else {
            self::$documents[\strtolower($unpurged->document)] = $unpurged;
        }

        if (self::$running) {
            return;
        }

        self::$running = true;
        if (Coroutine::create(self::run(...)) === false) {
            // As many run as may: the next failed purge tries again.
            self::$running = false;
        }
    }

    /**
     * Whether the cached copy of a document may be the one from before a write. The cache lower-cases its keys, so
     * every casing of an id is the same copy.
     */
    public static function holds(string $document, string $collection): bool
    {
        if (self::$documents === [] && self::$collections === []) {
            return false;
        }

        return isset(self::$documents[\strtolower($document)]) || isset(self::$collections[\strtolower($collection)]);
    }

    public static function count(): int
    {
        return \count(self::$documents) + \count(self::$collections);
    }

    /**
     * For a process about to end: try once more, then let go of what is left instead of keeping the process alive.
     */
    public static function finish(): void
    {
        self::promote();

        // Both attempts can yield. Keep the entries visible to readers and leave later writes for the next pass.
        $documents = self::$documents;
        $collections = self::$collections;
        self::repeat();

        $left = self::discard(self::$documents, $documents) + self::discard(self::$collections, $collections);

        if ($left > 0) {
            Console::warning("Warning: Ended with {$left} cache purges that never succeeded");
        }
    }

    private static function run(): void
    {
        try {
            while (self::count() > 0) {
                // A worker that has finished cancels what still runs in it, once, and ends only when all of it has ended.
                if (! Coroutine::sleep(self::INTERVAL)) {
                    self::finish();

                    return;
                }
                self::promote();
                self::repeat();
            }
        } finally {
            self::$running = false;
        }
    }

    private static function promote(): void
    {
        $patience = \time() - self::PATIENCE;
        foreach (self::$documents as $key => $unpurged) {
            if ($unpurged->failedAt <= $patience && $unpurged->definition !== '') {
                unset(self::$documents[$key]);
                self::$collections[\strtolower($unpurged->collection)] = $unpurged;
            }
        }
    }

    /**
     * Documents and collections each stop at their first failure: a cache that is away gets two attempts a second at most,
     * however much waits.
     */
    private static function repeat(): void
    {
        self::drain(self::$documents, static fn (Unpurged $unpurged) => $unpurged->purge());
        self::drain(self::$collections, static fn (Unpurged $unpurged) => $unpurged->retire());
    }

    /**
     * @param  array<string, Unpurged>  $waiting
     * @param  Closure(Unpurged): void  $attempt
     */
    private static function drain(array &$waiting, Closure $attempt): void
    {
        foreach ($waiting as $key => $unpurged) {
            try {
                $attempt($unpurged);
            } catch (Throwable) {
                // Its turn comes again after the others, which another cache may hold.
                if (self::release($waiting, $key, $unpurged)) {
                    $waiting[$key] = $unpurged;
                }

                return;
            }

            self::release($waiting, $key, $unpurged);
        }
    }

    /**
     * @param  array<string, Unpurged>  $waiting
     * @param  array<string, Unpurged>  $snapshot
     */
    private static function discard(array &$waiting, array $snapshot): int
    {
        $left = 0;
        foreach ($snapshot as $key => $unpurged) {
            if (self::release($waiting, $key, $unpurged)) {
                $left++;
            }
        }

        return $left;
    }

    /**
     * A write whose purge failed during the attempt left its own, which the attempt may have come too early for.
     *
     * @param  array<string, Unpurged>  $waiting
     */
    private static function release(array &$waiting, string $key, Unpurged $unpurged): bool
    {
        if (($waiting[$key] ?? null) !== $unpurged) {
            return false;
        }

        unset($waiting[$key]);

        return true;
    }
}
