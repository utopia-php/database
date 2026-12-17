<?php

declare(strict_types=1);

namespace Utopia\Database\Adapter\Redis;

final readonly class Swap
{
    /**
     * @param  string|null  $expected  The payload the key must still hold, or null when it must be absent
     * @param  string|null  $replacement  The payload to store, or null to delete the key
     */
    public function __construct(
        public string $key,
        public ?string $expected,
        public ?string $replacement,
    ) {
    }
}
