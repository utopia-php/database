<?php

namespace Tests\Unit\Hook;

use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Document;

/**
 * A SQLite adapter whose reads for update of one id answer as if another row had since taken the id.
 */
final class ReplacedRowSQLite extends SQLite
{
    public ?string $replaced = null;

    #[\Override]
    public function getDocument(Document $collection, string $id, array $queries = [], bool $forUpdate = false): Document
    {
        $document = parent::getDocument($collection, $id, $queries, $forUpdate);
        if ($forUpdate && $id === $this->replaced && ! $document->isEmpty()) {
            $document->setAttribute(Document::SEQUENCE, '999999');
        }

        return $document;
    }
}
