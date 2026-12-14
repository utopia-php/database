<?php

namespace Tests\Unit\Hook;

use Throwable;
use Utopia\Database\Adapter\SQLite;

/**
 * A SQLite adapter whose next outermost commit throws the failure it was given instead of committing.
 */
final class FailingCommitSQLite extends SQLite
{
    private ?Throwable $failure = null;

    public function failNextCommit(Throwable $failure): void
    {
        $this->failure = $failure;
    }

    #[\Override]
    public function commitTransaction(): bool
    {
        if ($this->failure !== null && $this->inTransaction === 1) {
            $failure = $this->failure;
            $this->failure = null;

            throw $failure;
        }

        return parent::commitTransaction();
    }
}
