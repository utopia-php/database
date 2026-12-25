<?php

namespace Utopia\Database\Adapter\Feature;

use Utopia\Database\Change;
use Utopia\Database\Document;

interface Upserts
{
    /**
     * Insert the change's new document, or update the stored one it replaces. A change with an empty old document is
     * inserted, and throws Duplicate when its id is already stored.
     */
    public function upsertDocument(Document $collection, Change $change): Document;

    /**
     * Insert or update each change's new document. With $increase, an update adds the new document's value of that
     * attribute to the stored one instead of replacing it. A change with an empty old document is inserted, and
     * throws Duplicate when its id is already stored, so that two writers creating the same document never both
     * succeed with the later one overwriting the earlier.
     *
     * @param  array<Change>  $changes
     * @return array<Document> The written documents, in the order of $changes
     */
    public function upsertDocuments(Document $collection, array $changes, ?string $increase = null): array;
}
