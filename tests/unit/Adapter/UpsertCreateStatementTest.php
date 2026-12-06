<?php

namespace Tests\Unit\Adapter;

use PDO;
use PDOStatement;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Database\Adapter\MariaDB;
use Utopia\Database\Adapter\Postgres;
use Utopia\Database\Adapter\SQL;
use Utopia\Database\Change;
use Utopia\Database\Document;

/**
 * An upsert inserts the documents it creates without a conflict clause, so that a document another writer created
 * first fails the insert instead of being overwritten, and updates the stored documents through the conflict clause.
 */
final class UpsertCreateStatementTest extends TestCase
{
    /** @var list<string> */
    private array $queries = [];

    /**
     * @return iterable<string, array{class-string<SQL>, string}>
     */
    public static function adapters(): iterable
    {
        yield 'MariaDB' => [MariaDB::class, 'ON DUPLICATE KEY UPDATE'];
        yield 'Postgres' => [Postgres::class, 'ON CONFLICT'];
    }

    /**
     * @param  class-string<SQL>  $adapter
     */
    #[DataProvider('adapters')]
    public function testACreatedDocumentIsInsertedWithoutAConflictClause(string $adapter, string $conflict): void
    {
        $this->adapter($adapter)->upsertDocuments($this->collection(), [
            new Change(new Document(), $this->document('created')),
        ]);

        $this->assertSame(1, \count($this->upserts()), 'The create is written in one statement');
        $this->assertStringStartsWith('INSERT INTO', \ltrim($this->upserts()[0]));
        $this->assertStringNotContainsString($conflict, $this->upserts()[0], 'A stored document with the id fails the insert');
    }

    /**
     * @param  class-string<SQL>  $adapter
     */
    #[DataProvider('adapters')]
    public function testAStoredDocumentIsUpdatedThroughTheConflictClause(string $adapter, string $conflict): void
    {
        $this->adapter($adapter)->upsertDocuments($this->collection(), [
            new Change($this->document('stored'), $this->document('stored')),
        ]);

        $this->assertSame(1, \count($this->upserts()));
        $this->assertStringContainsString($conflict, $this->upserts()[0]);
    }

    /**
     * @param  class-string<SQL>  $adapter
     */
    #[DataProvider('adapters')]
    public function testABatchWritesItsCreatesAndUpdatesInTheOrderGiven(string $adapter, string $conflict): void
    {
        $this->adapter($adapter)->upsertDocuments($this->collection(), [
            new Change($this->document('stored'), $this->document('stored')),
            new Change(new Document(), $this->document('created')),
            new Change(new Document(), $this->document('also created')),
            new Change($this->document('restored'), $this->document('restored')),
        ]);

        $upserts = $this->upserts();
        $this->assertSame(3, \count($upserts), 'Each run of creates or updates is written in one statement');
        $this->assertStringContainsString($conflict, $upserts[0], 'The stored document is updated first, through the conflict clause');
        $this->assertStringNotContainsString($conflict, $upserts[1], 'The created documents are inserted next, without a conflict clause');
        $this->assertStringContainsString($conflict, $upserts[2], 'The last stored document is updated last');
    }

    /**
     * @return list<string>
     */
    private function upserts(): array
    {
        return \array_values(\array_filter(
            $this->queries,
            static fn (string $query): bool => \str_contains($query, 'INSERT INTO') && \str_contains($query, 'notes'),
        ));
    }

    private function collection(): Document
    {
        return new Document([
            Document::ID => 'notes',
            'attributes' => [new Document([Document::ID => 'title', 'type' => 'string', 'size' => 64])],
        ]);
    }

    private function document(string $id): Document
    {
        return new Document([
            Document::ID => $id,
            Document::PERMISSIONS => [],
            Document::CREATED_AT => '2026-01-01 00:00:00.000',
            Document::UPDATED_AT => '2026-01-01 00:00:00.000',
            'title' => $id,
        ]);
    }

    /**
     * @param  class-string<SQL>  $class
     */
    private function adapter(string $class): SQL
    {
        $pdo = $this->createStub(PDO::class);
        $pdo->method('prepare')->willReturnCallback(function (string $query): PDOStatement {
            $this->queries[] = $query;
            $statement = $this->createStub(PDOStatement::class);
            $statement->method('execute')->willReturn(true);
            $statement->method('closeCursor')->willReturn(true);
            $statement->method('bindValue')->willReturn(true);

            return $statement;
        });

        $adapter = new $class($pdo);
        $adapter->setDatabase('database');
        $adapter->setNamespace('namespace');

        return $adapter;
    }
}
