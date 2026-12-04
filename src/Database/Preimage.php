<?php

namespace Utopia\Database;

/**
 * A document as it was stored when a write locked it, given to a {@see Hook\Preimages} hook once the write's
 * transaction has committed.
 *
 * A pre-image says that the row was locked for a write in a transaction that committed. It does not say the row was
 * changed: an update that changes nothing, or a write refused after the lock without failing the transaction, has
 * one too.
 */
final readonly class Preimage
{
    /**
     * @param  string  $collection  The collection's id
     * @param  string  $id  The id the document was stored under before the write, or the id it was created with
     * @param  Document|null  $before  The row as the adapter returned it, before casting and decode filters, so an
     *                                  encrypted attribute is still encrypted; null when no such row was stored
     * @param  int|string|null  $tenant  The adapter's tenant when the row was read
     * @param  int|string|null  $sequence  The sequence the document was created with, for a create; null otherwise
     */
    public function __construct(
        public string $collection,
        public string $id,
        public ?Document $before,
        public int|string|null $tenant = null,
        public int|string|null $sequence = null,
    ) {
    }

    /**
     * Whether a document was stored under the id before the write.
     */
    public function existed(): bool
    {
        return $this->before !== null;
    }
}
