<?php

namespace Utopia\Database\Cache;

use Closure;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;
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

    /** Only the owner promotes and retries. The sleeping coroutine owns no cache work. */
    private static ?int $owner = null;

    private static bool $finishing = false;

    private static ?Channel $done = null;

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

        if (self::$running || self::$finishing) {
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
        if (self::$owner === null) {
            if (self::count() > 0) {
                self::pass(true);
            }

            return;
        }

        self::$finishing = true;
        if (self::$owner === Coroutine::getCid()) {
            return;
        }

        // A caller can disconnect the cache as soon as we return. Cancellation also wakes pop().
        $done = self::$done ??= new Channel(1);
        while (self::$done === $done) {
            $done->pop();
        }
    }

    private static function run(): void
    {
        try {
            while (self::count() > 0) {
                if (! Coroutine::sleep(self::INTERVAL)) {
                    break;
                }
                if (self::$owner === null) {
                    self::pass(false);
                }
            }
        } finally {
            self::$running = false;
        }

        // Interrupted sleep leaves no retry coroutine to take care of later arrivals.
        if (self::count() > 0) {
            self::finish();
        }
    }

    private static function pass(bool $finish): void
    {
        /** @var int $owner */
        $owner = Coroutine::getCid();
        self::$owner = $owner;
        self::$finishing = $finish;
        try {
            if (! $finish) {
                self::repeat(false);
            }

            // A finish request may have arrived during an ordinary retry. Each final pass
            // lets go of its failures and leaves only newer writes for the next pass.
            while (self::$finishing && self::count() > 0) {
                $left = self::repeat(true);
                if ($left > 0) {
                    Console::warning("Warning: Ended with {$left} cache purges that never succeeded");
                }
            }
        } finally {
            $done = self::$done;
            self::$done = null;
            self::$owner = null;
            self::$finishing = false;
            $done?->close();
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
    private static function repeat(bool $finish): int
    {
        self::promote();
        $documents = self::$documents;
        $collections = self::$collections;
        self::drain(self::$documents, $documents, static fn (Unpurged $unpurged) => $unpurged->purge());
        self::drain(self::$collections, $collections, static fn (Unpurged $unpurged) => $unpurged->retire());

        return $finish ? self::discard(self::$documents, $documents) + self::discard(self::$collections, $collections) : 0;
    }

    /**
     * @param  array<string, Unpurged>  $waiting
     * @param  array<string, Unpurged>  $snapshot
     * @param  Closure(Unpurged): void  $attempt
     */
    private static function drain(array &$waiting, array $snapshot, Closure $attempt): void
    {
        foreach ($snapshot as $key => $unpurged) {
            if (($waiting[$key] ?? null) !== $unpurged) {
                continue;
            }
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
