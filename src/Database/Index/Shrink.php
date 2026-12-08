<?php

namespace Utopia\Database\Index;

use Utopia\Database\Index;

/**
 * @internal
 */
final readonly class Shrink
{
    public function __construct(
        public string $collection,
        public Index $index,
        public ?Index $rebuilt,
    ) {
    }
}
