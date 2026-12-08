<?php

namespace Utopia\Database\Index;

use Utopia\Database\Index;

/**
 * An index a removed column changes: rebuilt on the attributes it has left, or deleted when rebuilt is null.
 *
 * @internal
 */
final readonly class Change
{
    public function __construct(
        public string $collection,
        public Index $index,
        public ?Index $rebuilt,
    ) {
    }
}
