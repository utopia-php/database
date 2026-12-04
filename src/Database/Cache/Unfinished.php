<?php

namespace Utopia\Database\Cache;

/**
 * Writers whose registration this process could not remove when they finished, by the record that still holds them.
 * Every later change to that record removes them, so a cache that recovers stops blocking the collection on the
 * next access to it instead of when the writer times out.
 */
final class Unfinished
{
    /** @var array<string, array<string, int>> */
    private static array $tokens = [];

    public static function add(string $key, string $token): void
    {
        self::$tokens[$key][$token] = \time();
    }

    /**
     * @return list<string>
     */
    public static function of(string $key, int $timeout): array
    {
        if (! isset(self::$tokens[$key])) {
            return [];
        }

        $now = \time();
        foreach (self::$tokens[$key] as $token => $leftAt) {
            if ($leftAt + $timeout <= $now) {
                unset(self::$tokens[$key][$token]);
            }
        }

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

    public static function reset(): void
    {
        self::$tokens = [];
    }
}
