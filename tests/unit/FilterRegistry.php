<?php

namespace Tests\Unit;

use Utopia\Database\Database;
use Utopia\Database\Filter\Caching;

final class FilterRegistry extends Database
{
    /**
     * @return array<string, array{encode: callable, decode: callable, signature: string}>
     */
    public static function filters(): array
    {
        return self::$filters;
    }

    public static function defaultsRegistered(): bool
    {
        return self::$defaultFiltersRegistered;
    }

    /**
     * @param  array<string, array{encode: callable, decode: callable, signature: string}>  $filters
     */
    public static function restore(array $filters, bool $defaultsRegistered): void
    {
        self::$filters = $filters;
        self::$defaultFiltersRegistered = $defaultsRegistered;
    }

    /**
     * @return array<string, Caching>
     */
    public static function caching(): array
    {
        return self::$filterCaching;
    }

    /**
     * @param  array<string, Caching>  $caching
     */
    public static function restoreCaching(array $caching): void
    {
        self::$filterCaching = $caching;
    }

    public static function clear(): void
    {
        self::restore([], false);
    }
}
