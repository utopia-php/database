<?php

namespace Utopia\Database;

/**
 * A document as it was stored when a write locked it, given to a {@see Hook\Preimages} hook once the write's
 * transaction has committed.
 *
 * A pre-image says that the row was locked for a write in a transaction that committed. It does not say the row was
 * changed: an update that changes nothing, or an update or delete of a row whose time to live has passed, which
 * writes nothing and does not fail, has one too. Each hook is given its own copy.
 */
final readonly class Preimage
{
    /**
     * @param  string  $collection  The collection's id
     * @param  string  $id  The id the document was stored under before the write, or the id it was created with
     * @param  Document|null  $before  The whole row as the adapter returned it, before casting and decode filters,
     *                                  so an encrypted attribute is still encrypted and the shape is the adapter's:
     *                                  a SQL adapter gives an array attribute as its JSON string, MongoDB and Memory
     *                                  as an array. Null for a create: no row was stored under the id
     * @param  int|string|null  $tenant  The tenant the row belongs to: the document's under tenant per document,
     *                                   otherwise the adapter's
     * @param  int|string|null  $sequence  The sequence the document was created with, for a create; null otherwise
     * @param  bool  $confirmed  False when the commit could not be confirmed ({@see Exception\Unconfirmed}), or when
     *                           the write ran in a transaction its caller opened on the adapter, whose commit the
     *                           database does not see: the write may or may not be stored
     */
    public function __construct(
        public string $collection,
        public string $id,
        public ?Document $before,
        public int|string|null $tenant = null,
        public int|string|null $sequence = null,
        public bool $confirmed = true,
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
