<?php

namespace Utopia\Database\Cache;

/**
 * Writers whose registration this process could not remove when they finished, by the record that still holds them.
 * Every later change to that record removes them, so a cache that recovers stops blocking the collection on the
 * next access to it instead of when the writer times out.
 */
final class Unfinished
{
    /** @var array<string, array<string, int>> expiry of each token, by record */
    private static array $tokens = [];

    private static int $sweptAt = 0;

    public static function add(string $key, string $token, int $timeout): void
    {
        $now = \time();
        self::$tokens[$key][$token] = $now + $timeout;
        if (self::$sweptAt === $now) {
            return;
        }

        self::$sweptAt = $now;
        foreach (self::$tokens as $held => $tokens) {
            self::$tokens[$held] = \array_filter($tokens, static fn (int $expiry): bool => $expiry > $now);
            if (self::$tokens[$held] === []) {
                unset(self::$tokens[$held]);
            }
        }
    }

    /**
     * @return list<string>
     */
    public static function of(string $key): array
    {
        if (! isset(self::$tokens[$key])) {
            return [];
        }

        $now = \time();
        self::$tokens[$key] = \array_filter(self::$tokens[$key], static fn (int $expiry): bool => $expiry > $now);

        if (self::$tokens[$key] === []) {
            unset(self::$tokens[$key]);

            return [];
        }

        return \array_map('strval', \array_keys(self::$tokens[$key]));
    }

    /**
     * @param  list<string>  $tokens
     */
    public static function forget(string $key, array $tokens): void
    {
        foreach ($tokens as $token) {
            unset(self::$tokens[$key][$token]);
        }

        if ((self::$tokens[$key] ?? null) === []) {
            unset(self::$tokens[$key]);
        }
    }

    public static function count(): int
    {
        return \array_sum(\array_map('count', self::$tokens));
    }

    public static function reset(): void
    {
        self::$tokens = [];
        self::$sweptAt = 0;
    }
}
