<?php

namespace Tests\Unit\Documents\Interleaving;

use Closure;
use PDO;
use Utopia\Database\Adapter\SQLite as SQLiteAdapter;
use Utopia\Database\Change;
use Utopia\Database\Document;

/**
 * An in-memory SQLite engine that interleaves writes of the test's choosing, made through peer(), another
 * connection's adapter. SQLite locks the whole database, not rows, so the engine models a row lock itself: a write
 * to a row that a find of the open transaction read for update is held in $blocked, and runs once that transaction
 * ends, by commit or by rollback. A write to any other row lands at once.
 */
final class SQLite extends SQLiteAdapter
{
    use Interleaves;

    /**
     * Writes waiting for the open transaction to end.
     *
     * @var list<Closure(): mixed>
     */
    public array $blocked = [];

    /**
     * Runs once, before the next upsert reaches the engine.
     *
     * @var (Closure(Document): void)|null
     */
    public ?Closure $beforeUpsert = null;

    /**
     * Runs once, after the next rollback that leaves no transaction open.
     *
     * @var (Closure(): mixed)|null
     */
    public ?Closure $afterRollback = null;

    public int $upserts = 0;

    /**
     * Whether the engine runs a transaction's callback without a transaction, as a standalone MongoDB server does.
     */
    public bool $standalone = false;

    /**
     * The first of $reads made by the open transaction.
     */
    private int $opened = 0;

    public static function inMemory(): self
    {
        return new self(new PDO('sqlite::memory:'));
    }

    public function peer(): Peer
    {
        return new Peer($this);
    }

    /**
     * Run a concurrent write to a row: at once, or once the open transaction ends when it read the row for update.
     *
     * @param  Closure(): mixed  $write
     */
    public function concurrently(string $collection, string $id, Closure $write, int|string|null $tenant = null): void
    {
        if ($this->holds($collection, $id, $tenant)) {
            $this->blocked[] = $write;

            return;
        }

        $write();
    }

    private function holds(string $collection, string $id, int|string|null $tenant = null): bool
    {
        if (! $this->inTransaction()) {
            return false;
        }

        foreach (\array_slice($this->reads, $this->opened) as $read) {
            if (
                $read->locked
                && $read->collection === $collection
                && (string) $read->tenant === (string) $tenant
                && \in_array($id, $read->found, true)
            ) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param  array<Change>  $changes
     * @return array<Document>
     */
    #[\Override]
    public function upsertDocuments(Document $collection, array $changes, ?string $increase = null): array
    {
        $this->upserts++;

        $beforeUpsert = $this->beforeUpsert;
        $this->beforeUpsert = null;
        if ($beforeUpsert !== null) {
            $beforeUpsert($collection);
        }

        return parent::upsertDocuments($collection, $changes, $increase);
    }

    #[\Override]
    public function withTransaction(callable $callback): mixed
    {
        if ($this->standalone) {
            return $callback();
        }

        return parent::withTransaction($callback);
    }

    #[\Override]
    public function startTransaction(): bool
    {
        if (! $this->inTransaction()) {
            $this->opened = \count($this->reads);
        }

        return parent::startTransaction();
    }

    #[\Override]
    public function commitTransaction(): bool
    {
        $result = parent::commitTransaction();

        $this->release();

        return $result;
    }

    #[\Override]
    public function rollbackTransaction(): bool
    {
        $result = parent::rollbackTransaction();

        if (! $this->inTransaction()) {
            $afterRollback = $this->afterRollback;
            $this->afterRollback = null;
            if ($afterRollback !== null) {
                $afterRollback();
            }
        }

        $this->release();

        return $result;
    }

    private function release(): void
    {
        if ($this->inTransaction()) {
            return;
        }

        $blocked = $this->blocked;
        $this->blocked = [];
        foreach ($blocked as $write) {
            $write();
        }
    }
}
