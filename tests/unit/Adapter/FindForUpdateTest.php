<?php

namespace Tests\Unit\Adapter;

use PDO;
use PDOStatement;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None as NoCache;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\MySQL;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;

final class FindForUpdateTest extends TestCase
{
    /**
     * @var list<string>
     */
    private array $statements = [];

    public function testALockingFindReadsItsRowsForUpdate(): void
    {
        $this->adapter()->find($this->collection(), [Query::equal('title', ['value'])], forUpdate: true);

        $this->assertCount(1, $this->statements, 'A locking find should prepare exactly one statement');
        $this->assertStringEndsWith('FOR UPDATE', \trim($this->statements[0]), 'A locking find should end its statement with FOR UPDATE');
    }

    public function testALockingFindUsesTheIndexOfTheIdsItNames(): void
    {
        $this->adapter()->find($this->collection(), [Query::equal(Document::SEQUENCE, ['1'])], forUpdate: true);
        $this->adapter()->find($this->collection(), [Query::equal(Document::ID, ['a'])], forUpdate: true);
        $this->adapter()->find($this->collection(), [Query::equal('title', ['value'])], forUpdate: true);
        $this->adapter()->find($this->collection(), [Query::equal(Document::SEQUENCE, ['1'])]);

        $this->assertStringContainsString(' FORCE INDEX (`PRIMARY`) WHERE ', $this->statements[0]);
        $this->assertStringContainsString(' FORCE INDEX (`_uid`) WHERE ', $this->statements[1]);
        $this->assertStringNotContainsString('FORCE INDEX', $this->statements[2]);
        $this->assertStringNotContainsString('FORCE INDEX', $this->statements[3], 'A plain find leaves the index to the engine');
    }

    public function testAPlainFindDoesNotLockItsRows(): void
    {
        $this->adapter()->find($this->collection(), [Query::equal('title', ['value'])]);

        $this->assertCount(1, $this->statements, 'A plain find should prepare exactly one statement');
        $this->assertStringNotContainsString('FOR UPDATE', $this->statements[0], 'A plain find should not lock its rows');
    }

    public function testAnUnfilteredLockingFindLeavesTheFastPathAndLocks(): void
    {
        $this->adapter()->find($this->collection(), [], orderAttributes: [Document::SEQUENCE], orderTypes: [OrderDirection::Asc]);
        $this->adapter()->find($this->collection(), [], orderAttributes: [Document::SEQUENCE], orderTypes: [OrderDirection::Asc], forUpdate: true);

        $this->assertCount(2, $this->statements, 'Each find should prepare exactly one statement');
        $this->assertStringNotContainsString('FOR UPDATE', $this->statements[0], 'The unfiltered plain find should take the fast path without a lock');
        $this->assertStringEndsWith('FOR UPDATE', \trim($this->statements[1]), 'The unfiltered locking find should still lock its rows');
    }

    public function testALockingFindWithAJoinIsRefused(): void
    {
        $this->assertRefused([Query::join('orders', 'order', [Query::on(Document::ID, 'customerId')])]);
    }

    public function testALockingFindWithAnAggregationIsRefused(): void
    {
        $this->assertRefused([Query::count()]);
    }

    public function testALockingFindWithDistinctIsRefused(): void
    {
        $this->assertRefused([Query::distinct()]);
    }

    public function testALockingFindOnAnAdapterWithoutRowLocksReadsTheRow(): void
    {
        $database = new Database(new SQLite(new PDO('sqlite::memory:')), new Cache(new NoCache()));
        $database
            ->setDatabase('locking')
            ->setNamespace('locking')
            ->setAuthorization(new Authorization());
        $database->create();
        $database->createCollection(Collection::create(
            id: 'sessions',
            attributes: [Attribute::string(key: 'expiry', size: 32)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
            documentSecurity: false,
        ));
        $database->createDocument('sessions', new Document([Document::ID => 'session', 'expiry' => '2099']));

        $documents = $database->getAuthorization()->skip(static fn (): array => $database->getAdapter()->find(
            $database->getCollection('sessions'),
            [Query::equal(Document::ID, ['session'])],
            forUpdate: true,
        ));

        $this->assertCount(1, $documents, 'A locking find on SQLite should return the stored row');
        $this->assertSame('session', $documents[0]->getId(), 'A locking find on SQLite should return the stored row');
        $this->assertSame('2099', $documents[0]->getAttribute('expiry'), 'A locking find on SQLite should return the stored value');
    }

    /**
     * @param  array<Query>  $queries
     */
    private function assertRefused(array $queries): void
    {
        try {
            $this->adapter()->find($this->collection(), $queries, forUpdate: true);
            $this->fail('A locking find over rows that are not the collection\'s own should be refused');
        } catch (QueryException) {
            $this->assertSame([], $this->statements, 'A refused locking find should not prepare a statement');
        }
    }

    private function collection(): Document
    {
        return new Document([Document::ID => 'collection']);
    }

    private function adapter(): MySQL
    {
        $statement = self::createStub(PDOStatement::class);
        $statement->method('bindValue')->willReturn(true);
        $statement->method('execute')->willReturn(true);
        $statement->method('fetchAll')->willReturn([]);
        $statement->method('closeCursor')->willReturn(true);

        $pdo = self::createStub(PDO::class);
        $pdo->method('prepare')->willReturnCallback(function (string $sql) use ($statement): PDOStatement {
            $this->statements[] = $sql;

            return $statement;
        });

        $adapter = new MySQL($pdo);
        $adapter->setDatabase('database');
        $adapter->setNamespace('namespace');
        $authorization = new Authorization();
        $authorization->disable();
        $adapter->setAuthorization($authorization);

        return $adapter;
    }
}
