<?php

namespace Tests\E2E\Adapter\Scopes;

use Closure;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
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
     * Run $write once, after the next upsert has read the stored documents and before its first statement writes.
     *
     * @param  Closure(): void  $write
     * @param  Closure(): void  $upsert
     */
    private function beforeNextUpsert(Database $database, Closure $write, Closure $upsert): void
    {
        $transform = new class ($write) implements Transform {
            public bool $ran = false;

            public function __construct(private readonly Closure $write)
            {
            }

            #[\Override]
            public function transform(Event $event, string $query): string
            {
                if ($event === Event::DocumentsUpsert && ! $this->ran) {
                    $this->ran = true;
                    ($this->write)();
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
    }
}
