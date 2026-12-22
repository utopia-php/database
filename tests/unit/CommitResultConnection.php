<?php

namespace Tests\Unit;

use PDO;
use PDOException;
use PDOStatement;
use Throwable;

/**
 * A driver connection whose commits end with the results it is given. As a driver does, it still reports its
 * transaction after a commit that failed.
 */
final class CommitResultConnection extends PDO
{
    public int $commits = 0;

    /**
     * What the next executed statements fail with.
     *
     * @var list<PDOException>
     */
    public array $executions = [];

    private bool $transaction = false;

    /**
     * @param  list<Throwable|null>  $results  What each commit throws, or null for one that returns false
     */
    public function __construct(private array $results)
    {
    }

    #[\Override]
    public function beginTransaction(): bool
    {
        return $this->transaction = true;
    }

    #[\Override]
    public function commit(): bool
    {
        $this->commits++;

        if ($this->results !== []) {
            $result = \array_shift($this->results);

            return $result === null ? false : throw $result;
        }

        $this->transaction = false;

        return true;
    }

    #[\Override]
    public function rollBack(): bool
    {
        $this->transaction = false;

        return true;
    }

    #[\Override]
    public function inTransaction(): bool
    {
        return $this->transaction;
    }

    #[\Override]
    public function exec(string $statement): int
    {
        if ($this->executions !== []) {
            throw \array_shift($this->executions);
        }

        return 0;
    }

    /**
     * @param  array<mixed>  $options
     */
    #[\Override]
    public function prepare(string $query, array $options = []): PDOStatement
    {
        return new class () extends PDOStatement {
            public function __construct()
            {
            }

            /**
             * @param  array<mixed>|null  $params
             */
            #[\Override]
            public function execute(?array $params = null): bool
            {
                return true;
            }
        };
    }
}
