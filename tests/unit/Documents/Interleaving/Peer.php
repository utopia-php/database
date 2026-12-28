<?php

namespace Tests\Unit\Documents\Interleaving;

use LogicException;
use PDO;
use Utopia\Database\Adapter\SQLite as SQLiteAdapter;

/**
 * Another connection's adapter over the engine's own connection. SQLite admits one writer per database, so a write
 * that another engine would let land while the engine's transaction is open runs inside it here, in a savepoint of
 * its own, instead of beginning a transaction that would roll the engine's back.
 */
final class Peer extends SQLiteAdapter
{
    private const string SAVEPOINT = 'concurrent';

    private readonly PDO $connection;

    private bool $enclosed = false;

    public function __construct(private readonly SQLite $engine)
    {
        $connection = $engine->getDriver();
        if (! $connection instanceof PDO) {
            throw new LogicException('A peer shares the engine\'s PDO');
        }

        parent::__construct($connection);
        $this->connection = $connection;
    }

    #[\Override]
    public function startTransaction(): bool
    {
        if ($this->inTransaction === 0 && $this->engine->inTransaction()) {
            $this->connection->exec('SAVEPOINT '.self::SAVEPOINT);
            $this->enclosed = true;
            $this->inTransaction = 1;

            return true;
        }

        return parent::startTransaction();
    }

    #[\Override]
    public function commitTransaction(): bool
    {
        if ($this->enclosed && $this->inTransaction === 1) {
            $this->connection->exec('RELEASE SAVEPOINT '.self::SAVEPOINT);
            $this->enclosed = false;
            $this->inTransaction = 0;

            return true;
        }

        return parent::commitTransaction();
    }

    #[\Override]
    public function rollbackTransaction(): bool
    {
        if ($this->enclosed && $this->inTransaction === 1) {
            $this->connection->exec('ROLLBACK TO SAVEPOINT '.self::SAVEPOINT);
            $this->connection->exec('RELEASE SAVEPOINT '.self::SAVEPOINT);
            $this->enclosed = false;
            $this->inTransaction = 0;

            return true;
        }

        return parent::rollbackTransaction();
    }
}
