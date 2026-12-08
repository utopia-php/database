<?php

namespace Tests\Unit\Indexes;

use RuntimeException;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Index;

final class RefusingMemory extends Memory
{
    public const string MESSAGE = 'the engine refused the index';

    public bool $armed = false;

    public function __construct(private readonly string $refused, private readonly int $size = 1)
    {
        parent::__construct();
    }

    #[\Override]
    public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
    {
        if ($this->armed && $index->key === $this->refused && \count($index->attributes) >= $this->size) {
            throw new RuntimeException(self::MESSAGE);
        }

        return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
    }
}
