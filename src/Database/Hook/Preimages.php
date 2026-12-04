<?php

namespace Utopia\Database\Hook;

use Utopia\Database\Database;
use Utopia\Database\Preimage;
use Utopia\Query\Hook;

/**
 * Hook for the documents a transaction's writes started from.
 *
 * capture() is given one {@see Preimage} per document a write locked: the row as it was stored, or the fact that
 * none was. It is called after the outermost transaction has committed, in the order the writes locked their rows,
 * and never for a write that was rolled back, whether by the transaction, by one of its retried attempts or by a
 * savepoint ({@see Database::withSavepoint()}) inside a transaction that went on to commit.
 *
 * updateDocument(), deleteDocument(), increaseDocumentAttribute() and decreaseDocumentAttribute() give the row they
 * already load for update, so a registered hook costs them a copy of that row and no query. updateDocuments() and
 * deleteDocuments() find their documents before their transaction starts, so with a hook registered they read each
 * row of a batch again, for update, inside it; a row gone by then is given as not stored. createDocument() and
 * createDocuments() give each created document as not stored, with the sequence it was created with, which costs
 * createDocuments() a read of its batch's sequences. createDocuments() told to skip duplicates, upsertDocument() and
 * upsertDocuments() give nothing.
 *
 * A row is given each time a write locks it, so a document written twice in a transaction is given twice, the second
 * time as the first write left it. A pre-image is not proof of a change: see {@see Preimage}.
 *
 * With no hook registered no row is copied and nothing is queued. A hook that throws does not fail the write, which
 * has committed: the failure is logged and the remaining pre-images are still given. Writes to
 * {@see Database::METADATA} give nothing.
 */
interface Preimages extends Hook
{
    public function capture(Preimage $preimage): void;
}
