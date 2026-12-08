<?php

namespace Tests\Unit\Indexes;

use Utopia\Database\Adapter\Memory;
use Utopia\Database\Exception\Unique as UniqueException;
use Utopia\Database\Index;

final class RefusingMemory extends Memory
{
    public bool $armed = false;

    public function __construct(private readonly string $refused, private readonly int $size = 1)
    {
        parent::__construct();
    }

    #[\Override]
    public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
    {
        if ($this->armed && $index->key === $this->refused && \count($index->attributes) >= $this->size) {
            throw new UniqueException(UniqueException::MESSAGE);
        }

        return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
    }
}
