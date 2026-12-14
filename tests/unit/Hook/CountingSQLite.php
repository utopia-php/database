<?php

namespace Tests\Unit\Hook;

use Tests\Unit\Event\HookFixture;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Document;

/**
 * A SQLite adapter that counts the rows it is asked to read one at a time and the sequence lookups it is asked for.
 */
final class CountingSQLite extends SQLite
{
    private int $reads = 0;

    private int $sequenceLookups = 0;

    /**
     * @return array{int, int} The row reads and the sequence lookups since the last call
     */
    public function take(): array
    {
        $counts = [$this->reads, $this->sequenceLookups];
        $this->reads = 0;
        $this->sequenceLookups = 0;

        return $counts;
    }

    #[\Override]
    public function getDocument(Document $collection, string $id, array $queries = [], bool $forUpdate = false): Document
    {
        if ($collection->getId() === HookFixture::COLLECTION) {
            $this->reads++;
        }

        return parent::getDocument($collection, $id, $queries, $forUpdate);
    }

    #[\Override]
    public function getSequences(Document $collection, array $documents): array
    {
        $this->sequenceLookups++;

        return parent::getSequences($collection, $documents);
    }
}
