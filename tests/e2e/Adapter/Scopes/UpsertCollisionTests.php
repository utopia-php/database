<?php

namespace Tests\E2E\Adapter\Scopes;

use Closure;
use Utopia\Database\Adapter\SQL;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Unique as UniqueException;
use Utopia\Database\Hook\Transform;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;

/**
 * An upsert's create that collides, with a second connection writing between the upsert's read and its insert. It may
 * merge onto the document of its own id only, never onto another one that holds its unique value or its sequence.
 */
trait UpsertCollisionTests
{
    private const string COLLIDING = 'upsertCollisions';

    public function testAnUpsertsCreateNeverMergesOntoTheHolderOfItsUniqueValue(): void
    {
        [$database] = $this->collidingDatabases();
        $before = $this->colliding($database);

        $this->assertUpsertThrows(UniqueException::class, $database, [$this->collidingRow('a', ['slug' => 'x', 'num' => 2])]);

        $this->assertSame($before, $this->colliding($database));
    }

    public function testAUniqueValueThatNamesTheDocumentIdKeyIsStillAUniqueConflict(): void
    {
        [$database] = $this->collidingDatabases();
        $slug = "for key '_uid'";
        $database->createDocument(self::COLLIDING, $this->collidingRow('named', ['slug' => $slug, 'num' => 1]));
        $before = $this->colliding($database);

        $this->assertUpsertThrows(UniqueException::class, $database, [$this->collidingRow('a', ['slug' => $slug, 'num' => 2])]);

        $this->assertSame($before, $this->colliding($database));
    }

    public function testARetriedCreateNeverMergesOntoTheHolderOfItsUniqueValue(): void
    {
        [$database, $other] = $this->collidingDatabases();
        $before = $this->colliding($database);

        $this->beforeNextUpsert($database, function () use ($other): void {
            $other->createDocument(self::COLLIDING, $this->collidingRow('a', ['slug' => 'a', 'num' => 5]));
        }, function () use ($database): void {
            $this->assertUpsertThrows(UniqueException::class, $database, [$this->collidingRow('a', ['slug' => 'x', 'num' => 2])]);
        });

        $this->assertSame(['a' => ['a', 5, null]] + $before, $this->colliding($database));
    }

    public function testABatchWithACollidingCreateWritesNothingWhenAnotherCreateOfItIsRetried(): void
    {
        [$database, $other] = $this->collidingDatabases();
        $before = $this->colliding($database);

        $this->beforeNextUpsert($database, function () use ($other): void {
            $other->createDocument(self::COLLIDING, $this->collidingRow('b', ['slug' => 'b', 'num' => 5]));
        }, function () use ($database): void {
            $this->assertUpsertThrows(UniqueException::class, $database, [
                $this->collidingRow('b', ['num' => 6]),
                $this->collidingRow('a', ['slug' => 'x', 'num' => 2]),
                $this->collidingRow('c', ['slug' => 'c', 'num' => 3]),
            ]);
        });

        $this->assertSame(['b' => ['b', 5, null]] + $before, $this->colliding($database));
    }

    public function testACreateWithAnotherDocumentsSequenceIsRefused(): void
    {
        [$database] = $this->collidingDatabases();
        $before = $this->colliding($database);
        $sequence = $database->getDocument(self::COLLIDING, 'x')->getSequence();

        $database->withPreserveSequence(true, function () use ($database, $sequence): void {
            $this->assertUpsertThrows(DuplicateException::class, $database, [
                $this->collidingRow('a', [Document::SEQUENCE => $sequence, 'slug' => 'a', 'num' => 2]),
            ]);
        });

        $this->assertSame($before, $this->colliding($database));
    }

    public function testTwoCreatesOfTheSameDocumentKeepTheAttributesOfBoth(): void
    {
        [$database, $other] = $this->collidingDatabases();
        $before = $this->colliding($database);

        $this->beforeNextUpsert($database, function () use ($other): void {
            $other->upsertDocument(self::COLLIDING, $this->collidingRow('a', ['slug' => 'a', 'num' => 5]));
        }, function () use ($database): void {
            $this->assertSame(1, $database->upsertDocuments(self::COLLIDING, [$this->collidingRow('a', ['note' => 'kept'])]));
        });

        $this->assertSame(['a' => ['a', 5, 'kept']] + $before, $this->colliding($database));
    }

    public function testACreateRunsAgainWhenTheDocumentItCollidedWithWasDeleted(): void
    {
        [$database, $other] = $this->collidingDatabases();
        $before = $this->colliding($database);

        $this->beforeNextUpsert($database, function () use ($other): void {
            $other->createDocument(self::COLLIDING, $this->collidingRow('a', ['slug' => 'a', 'num' => 5, 'note' => 'gone']));
        }, function () use ($database): void {
            $this->assertSame(2, $database->upsertDocuments(self::COLLIDING, [
                $this->collidingRow('a', ['num' => 1]),
                $this->collidingRow('x', ['num' => 1]),
            ], increase: 'num'));
        }, $this->deleting($other, 'a'));

        $this->assertSame(['a' => [null, 1, null], 'x' => ['x', 2, null]] + $before, $this->colliding($database));
    }

    public function testACreateRunAgainIsStillRefusedAnotherDocumentsUniqueValue(): void
    {
        [$database, $other] = $this->collidingDatabases();
        $before = $this->colliding($database);

        $this->beforeNextUpsert($database, function () use ($other): void {
            $other->createDocument(self::COLLIDING, $this->collidingRow('a', ['slug' => 'x2', 'num' => 5]));
        }, function () use ($database): void {
            $this->assertUpsertThrows(UniqueException::class, $database, [
                $this->collidingRow('a', ['num' => 2]),
                $this->collidingRow('b', ['slug' => 'x', 'num' => 2]),
            ]);
        }, $this->deleting($other, 'a'));

        $this->assertSame($before, $this->colliding($database));
    }

    public function testTwoCreatesOfTheSameDocumentKeepTheAttributesOfBothInsideATransaction(): void
    {
        [$database, $other] = $this->collidingDatabases();
        $before = $this->colliding($database);

        $this->beforeNextUpsert($database, function () use ($other): void {
            $other->upsertDocument(self::COLLIDING, $this->collidingRow('a', ['slug' => 'a', 'num' => 5]));
        }, function () use ($database): void {
            $database->withTransaction(function () use ($database): void {
                $database->find(self::COLLIDING);
                $database->upsertDocuments(self::COLLIDING, [$this->collidingRow('a', ['note' => 'kept'])]);
            });
        });

        $this->assertSame(['a' => ['a', 5, 'kept']] + $before, $this->colliding($database));
    }

    /**
     * Shared tables hold every tenant's documents under the same ids, stored between each other. While an upsert holds
     * its locks, a second connection asks which rows are free, then writes as the other tenant.
     */
    public function testAnUpsertLocksNoRowOfAnotherTenant(): void
    {
        [$database, $other] = $this->collidingDatabases();
        $adapter = $other->getAdapter();
        if (! $database->hasSharedTables() || ! $adapter instanceof SQL) {
            $this->markTestSkipped('Needs shared tables on a SQL engine.');
        }

        $tenant = (int) $database->getTenant();
        $neighbour = $tenant + 1;
        $definition = $database->getCollection(self::COLLIDING);
        $database->withTenant($neighbour, static fn (): Collection => $database->createCollection($definition));
        $rows = fn (int $from, int $to, int $num): array => \array_map(
            fn (int $index): Document => $this->collidingRow("row{$index}", ['slug' => "row{$index}", 'num' => $num]),
            \range($from, $to),
        );
        for ($from = 0; $from < 1000; $from += 50) {
            foreach ([$tenant, $neighbour] as $owner) {
                $database->withTenant($owner, static fn (): int => $database->createDocuments(self::COLLIDING, $rows($from, $from + 49, 1)));
            }
        }

        $adapter->rawMutation('SET SESSION innodb_lock_wait_timeout = 1');
        $table = "`{$other->getDatabase()}`.`{$other->getNamespace()}_".self::COLLIDING.'`';
        $free = static fn (int $owner): int => \count($adapter->rawQuery("SELECT _id FROM {$table} FORCE INDEX (PRIMARY) WHERE _tenant = {$owner} FOR UPDATE SKIP LOCKED"));
        $found = [];
        $blocked = null;

        $this->beforeNextUpsert($database, function () use ($other, $free, $tenant, $neighbour, &$found, &$blocked): void {
            $found = [$free($tenant), $free($neighbour)];
            try {
                $other->withTenant($neighbour, function () use ($other): void {
                    foreach (['row0', 'row500', 'row999'] as $id) {
                        $other->updateDocument(self::COLLIDING, $id, new Document(['num' => 7]));
                    }
                    foreach (['aaa', 'row500a', 'zzz'] as $id) {
                        $other->createDocument(self::COLLIDING, $this->collidingRow($id, ['slug' => $id, 'num' => 7]));
                    }
                });
            } catch (DatabaseException $error) {
                $blocked = $error->getMessage();
            }
        }, function () use ($database, $rows): void {
            $this->assertSame(1000, $database->upsertDocuments(self::COLLIDING, $rows(0, 999, 2)));
        });

        $this->assertSame([1, 1000], $found, 'The upsert locks its 1,000 rows, not its tenant\'s other row and none of the other tenant');
        $this->assertNull($blocked, 'The other tenant writes while the locks are held');
        $this->assertSame(1000, $database->count(self::COLLIDING, [Query::equal('num', [2])]));
        $this->assertSame(6, $other->withTenant($neighbour, static fn (): int => $other->count(self::COLLIDING, [Query::equal('num', [7])])));
    }

    /**
     * @return array{Database, Database}
     */
    private function collidingDatabases(): array
    {
        $database = $this->getDatabase();
        $other = $this->secondConnection();
        if ($other === null) {
            $this->markTestSkipped('Needs a second connection to the same database.');
        }

        try {
            $database->deleteCollection(self::COLLIDING);
        } catch (NotFoundException) {
            // The first test finds none
        }
        $database->createCollection(Collection::create(
            id: self::COLLIDING,
            attributes: [
                Attribute::string(key: 'slug', size: 64),
                Attribute::integer(key: 'num'),
                Attribute::string(key: 'note', size: 64),
            ],
            indexes: [Index::unique(key: 'slugUnique', attributes: ['slug'], lengths: [64])],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
        ));
        $database->createDocument(self::COLLIDING, $this->collidingRow('x', ['slug' => 'x', 'num' => 1]));

        return [$database, $other];
    }

    /**
     * @param  array<string, mixed>  $attributes
     */
    private function collidingRow(string $id, array $attributes): Document
    {
        return new Document([Document::ID => $id] + $attributes);
    }

    /**
     * @return array<string, array{mixed, mixed, mixed}> The slug, number and note of each stored document, by its id
     */
    private function colliding(Database $database): array
    {
        $rows = [];
        foreach ($database->find(self::COLLIDING, [Query::orderAsc(Document::ID)]) as $document) {
            $rows[$document->getId()] = [$document->getAttribute('slug'), $document->getAttribute('num'), $document->getAttribute('note')];
        }

        return $rows;
    }

    /**
     * @param  class-string<DuplicateException>  $expected
     * @param  array<Document>  $documents
     */
    private function assertUpsertThrows(string $expected, Database $database, array $documents): void
    {
        $thrown = null;
        try {
            $database->upsertDocuments(self::COLLIDING, $documents);
        } catch (DuplicateException $error) {
            $thrown = $error::class;
        }

        $this->assertSame($expected, $thrown);
    }

    /**
     * @return Closure(): void
     */
    private function deleting(Database $database, string $id): Closure
    {
        return static function () use ($database, $id): void {
            $database->getAuthorization()->skip(static fn (): bool => $database->deleteDocument(self::COLLIDING, $id));
        };
    }

    /**
     * Run $write once, after the next upsert has read the stored documents and before its first statement writes, and
     * $then, when given, before the next read after it.
     *
     * @param  Closure(): void  $write
     * @param  Closure(): void  $upsert
     * @param  (Closure(): void)|null  $then
     */
    private function beforeNextUpsert(Database $database, Closure $write, Closure $upsert, ?Closure $then = null): void
    {
        $transform = new class ($write, $then) implements Transform {
            public bool $ran = false;

            public function __construct(private readonly Closure $write, public ?Closure $then)
            {
            }

            #[\Override]
            public function transform(Event $event, string $query): string
            {
                if ($event === Event::DocumentsUpsert && ! $this->ran) {
                    $this->ran = true;
                    ($this->write)();
                } elseif ($event === Event::DocumentFind && $this->ran && $this->then !== null) {
                    $then = $this->then;
                    $this->then = null;
                    $then();
                }

                return $query;
            }
        };

        $adapter = $database->getAdapter();
        $adapter->addTransform(self::COLLIDING, $transform);
        try {
            $upsert();
        } finally {
            $adapter->removeTransform(self::COLLIDING);
        }

        $this->assertTrue($transform->ran, 'The concurrent write ran before the upsert wrote');
        $this->assertNull($transform->then, 'The write after it ran before the next read');
    }
}
