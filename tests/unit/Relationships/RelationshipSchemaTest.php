<?php

namespace Tests\Unit\Relationships;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Tests\Unit\Event\RecordingLifecycle;
use Tests\Unit\Support\StderrCapture;
use Tests\Unit\Support\VerdictMemory;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update as AttributeUpdate;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Refused as RefusedException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Role;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;

final class RelationshipSchemaTest extends TestCase
{
    /**
     * @return array<string, array{Closure(): Adapter}>
     */
    public static function adapters(): array
    {
        return [
            'memory' => [static fn (): Adapter => new Memory()],
            'sqlite' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:'))],
        ];
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testRenamingARelationshipWhoseIndexIsGoneKeepsTheOldKey(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->deleteIndex('books', '_index_author');

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer'));
            $this->fail('a relationship whose index is gone cannot be renamed');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to update relationship indexes for 'author': Index not found", $error->getMessage());
            $this->assertInstanceOf(NotFoundException::class, $error->getPrevious());
        }

        $keys = $this->attributeKeys($database, 'books');
        $this->assertContains('author', $keys);
        $this->assertNotContains('writer', $keys);
        $this->assertSame('author', $this->relationship($database, 'authors', 'books')->twoWayKey);
    }

    public function testIndexesOfTheMetadataCollectionCannotBeRenamed(): void
    {
        $database = $this->database(new Memory());
        $before = $this->indexKeys($database, Database::METADATA);

        try {
            $database->renameIndex(Database::METADATA, '_key_title', 'renamed');
            $this->fail('the metadata collection\'s indexes must not be changed');
        } catch (NotFoundException $error) {
            $this->assertSame('Index not found', $error->getMessage());
        }

        $this->assertSame($before, $this->indexKeys($database, Database::METADATA));

        try {
            $database->renameIndex('books', 'missing', 'renamed');
            $this->fail('an unknown index cannot be changed');
        } catch (NotFoundException $error) {
            $this->assertSame('Index not found', $error->getMessage());
        }
    }

    public function testAFailedDefinitionUpdateReversesTheSchemaRename(): void
    {
        $renames = [];
        $failure = new RuntimeException('the related definition could not be written');
        $adapter = $this->memory([
            'updateRelationship' => static function (Relationship $relationship, ?string $newKey, ?string $newTwoWayKey) use (&$renames): ?bool {
                $renames[] = "{$relationship->key}->{$newKey}";

                return null;
            },
        ]);
        $database = $this->intercepting($adapter, attributeMeta: static function (string $collection, string $id) use ($failure): void {
            if ($collection === 'authors' && $id === 'books') {
                throw $failure;
            }
        });
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer'));
            $this->fail('a failed definition update must fail the rename');
        } catch (DatabaseException $error) {
            $this->assertSame($failure, $error->getPrevious());
        }

        $this->assertSame(['author->writer', 'writer->author'], $renames);
        $this->assertContains('author', $this->attributeKeys($database, 'books'), 'the definition that was written is restored with the schema');
        $this->assertNotContains('writer', $this->attributeKeys($database, 'books'));
        $this->assertSame('books', $this->relationship($database, 'books', 'author')->twoWayKey);
        $this->assertSame('author', $this->relationship($database, 'authors', 'books')->twoWayKey);
    }

    public function testAFailedIndexRenameAfterAOneWayFlipUndoesExactlyTheSchemaRename(): void
    {
        $calls = [];
        $adapter = $this->memory([
            'updateRelationship' => static function (Relationship $relationship, ?string $newKey, ?string $newTwoWayKey, ?bool $twoWay) use (&$calls): ?bool {
                $calls[] = [$relationship->key, $relationship->twoWayKey, $newKey, $newTwoWayKey, $twoWay];

                return null;
            },
        ]);
        $database = $this->database($adapter);
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'library', twoWayKey: 'owner'));
        $database->deleteIndex('books', '_index_library');

        try {
            $database->updateRelationship('books', 'library', new Update(key: 'shelf', twoWayKey: 'keeper', twoWay: false));
            $this->fail('a flip whose relationship index is gone must fail');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to update relationship indexes for 'library': Index not found", $error->getMessage());
        }

        $this->assertSame([
            ['library', 'owner', 'shelf', 'keeper', false],
            ['shelf', 'keeper', 'library', 'owner', false],
        ], $calls, 'the undo reverses the forward rename with the same direction, so it moves no field the forward call left');
        $this->assertTrue($this->relationship($database, 'books', 'library')->twoWay);
    }

    public function testASchemaRenameTheAdapterRefusesToReverseIsAnIncompleteRollback(): void
    {
        $calls = 0;
        $database = $this->database($this->memory([
            'updateRelationship' => static function () use (&$calls): ?bool {
                return ++$calls > 1 ? false : null;
            },
        ]));
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'library', twoWayKey: 'owner'));
        $database->deleteIndex('books', '_index_library');

        try {
            $database->updateRelationship('books', 'library', new Update(key: 'shelf'));
            $this->fail('a rename whose relationship index is gone must fail');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to restore relationship 'library' (rollback incomplete): Failed to rename relationship 'shelf' back to 'library' | Cause: Index not found", $error->getMessage());
            $this->assertInstanceOf(NotFoundException::class, $error->getPrevious());
        }

        $this->assertSame(2, $calls);
    }

    public function testAnIndexRestoreThatFailsAfterARefusedUndoIsReportedWithIt(): void
    {
        $calls = 0;
        /** @var bool $armed */
        $armed = false;
        $database = $this->database($this->memory([
            'updateRelationship' => static function () use (&$calls): ?bool {
                return ++$calls > 1 ? false : null;
            },
            'createIndex' => static function (string $collection, Index $index) use (&$armed): ?bool {
                if ($armed && $index->key === 'name_owner') {
                    throw new RuntimeException('the unique index could not be rebuilt');
                }

                return null;
            },
        ]));
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'library', twoWayKey: 'owner'));
        $database->createIndex('authors', Index::unique(key: 'name_owner', attributes: ['name', 'owner']));
        $database->deleteIndex('books', '_index_library');
        $armed = true;

        try {
            $database->updateRelationship('books', 'library', new Update(key: 'shelf', twoWay: false));
            $this->fail('a flip whose relationship index is gone must fail');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to restore relationship 'library' (rollback incomplete): Failed to rename relationship 'shelf' back to 'library' | Failed to restore the indexes of 'authors' (rollback incomplete): the unique index could not be rebuilt | Cause: Index not found", $error->getMessage());
            $this->assertInstanceOf(NotFoundException::class, $error->getPrevious());
            $this->assertSame('Index not found', $error->getPrevious()->getMessage());
        }

        $this->assertSame(2, $calls);
    }

    public function testAFailedJunctionDefinitionUpdateRestoresBothSides(): void
    {
        $failure = new RuntimeException('the junction definition could not be written');
        $database = $this->intercepting(new Memory(), attributeMeta: static function (string $collection, string $id) use ($failure): void {
            if (\str_starts_with($collection, '_') && $id === 'writers') {
                throw $failure;
            }
        });
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));

        try {
            $database->updateRelationship('books', 'writers', new Update(key: 'authors_of', twoWayKey: 'written'));
            $this->fail('a failed junction definition update must fail the rename');
        } catch (DatabaseException $error) {
            $this->assertSame($failure, $error->getPrevious());
        }

        $this->assertContains('writers', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('authors_of', $this->attributeKeys($database, 'books'));
        $this->assertContains('works', $this->attributeKeys($database, 'authors'));
        $this->assertNotContains('written', $this->attributeKeys($database, 'authors'));
        $this->assertSame('works', $this->relationship($database, 'books', 'writers')->twoWayKey);
        $this->assertSame('writers', $this->relationship($database, 'authors', 'works')->twoWayKey);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAFailedSecondIndexRenameReversesTheFirstAndTheDefinitions(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'library', twoWayKey: 'owner'));
        $database->deleteIndex('authors', '_index_owner');
        $physical = $this->schemaIndexIds($database, 'books');

        try {
            $database->updateRelationship('books', 'library', new Update(key: 'shelf', twoWayKey: 'keeper'));
            $this->fail('a rename whose second index is gone must fail');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to update relationship indexes for 'library': Index not found", $error->getMessage());
        }

        $this->assertSame(['library'], $this->indexAttributes($database, 'books', '_index_library'));
        $this->assertNull($this->index($database, 'books', '_index_shelf'));
        $this->assertContains('library', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('shelf', $this->attributeKeys($database, 'books'));
        $this->assertContains('owner', $this->attributeKeys($database, 'authors'));
        $this->assertNotContains('keeper', $this->attributeKeys($database, 'authors'));
        $this->assertSame($physical, $this->schemaIndexIds($database, 'books'), 'the physical index is back under its old name');
    }

    public function testRelationshipSchemaChangesNeedTheRelationshipsFeature(): void
    {
        $database = new Database($this->createStub(Adapter::class), new Cache(new None()));

        foreach ([
            static fn (): Relationship => $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors')),
            static fn (): Relationship => $database->updateRelationship('books', 'author', new Update(key: 'writer')),
            static fn () => $database->deleteRelationship('books', 'author'),
        ] as $change) {
            try {
                $change();
                $this->fail('an adapter without relationships must refuse the change');
            } catch (DatabaseException $error) {
                $this->assertSame('Adapter does not support relationships', $error->getMessage());
            }
        }
    }

    public function testAnAdapterThatDoesNotCreateTheRelationshipFailsTheCreate(): void
    {
        $adapter = $this->memory([
            'createRelationship' => static fn (): bool => false,
            'deleteCollection' => static fn (string $id): never => throw new RuntimeException("cannot drop {$id}"),
        ]);
        $database = $this->database($adapter);

        $error = null;
        $log = StderrCapture::during(function () use ($database, &$error): void {
            try {
                $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));
            } catch (DatabaseException $caught) {
                $error = $caught;
            }
        });

        $this->assertInstanceOf(RefusedException::class, $error);
        $this->assertSame('Failed to create relationship', $error->getMessage());
        $this->assertStringContainsString('Failed to cleanup junction collection', $log);
        $this->assertNotContains('writers', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('works', $this->attributeKeys($database, 'authors'));
    }

    public function testARelationshipOnlyInTheSchemaIsAdopted(): void
    {
        $database = $this->database($this->memory([
            'createRelationship' => static fn (): never => throw new DuplicateException('Relationship already exists in the schema'),
        ]));

        $this->assertSame('author', $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'))->key);
        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertContains('books', $this->attributeKeys($database, 'authors'));

        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $author = $database->getDocument('books', 'notes')->getAttribute('author');
        $this->assertInstanceOf(Document::class, $author);
        $this->assertSame('ada', $author->getId());
    }

    public function testAFailedDefinitionWriteRollsBackAndLogsTheFailedCleanups(): void
    {
        $adapter = $this->memory([
            'deleteRelationship' => static fn (): never => throw new RuntimeException('cannot drop the relationship'),
            'deleteCollection' => static fn (string $id): never => throw new RuntimeException("cannot drop {$id}"),
        ]);
        $database = $this->intercepting($adapter, update: static function (string $collection, string $id, Document $document): void {
            if ($collection === Database::METADATA && $id === 'books' && \in_array('writers', self::keysOf($document), true)) {
                throw new RuntimeException('the definition could not be written');
            }
        });

        $error = null;
        $log = StderrCapture::during(function () use ($database, &$error): void {
            try {
                $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));
            } catch (DatabaseException $caught) {
                $error = $caught;
            }
        });

        $this->assertInstanceOf(DatabaseException::class, $error);
        $this->assertStringStartsWith('Failed to create relationship: ', $error->getMessage());
        $this->assertStringContainsString("Failed to cleanup relationship 'writers': ", $log);
        $this->assertStringContainsString('Failed to cleanup junction collection', $log);
        $this->assertNotContains('writers', $this->attributeKeys($database, 'books'));
    }

    public function testAFailedIndexRollsBackAndLogsTheFailedIndexAndDefinitionCleanups(): void
    {
        $adapter = $this->memory([
            'createIndex' => static fn (string $collection, Index $index): ?bool => $index->key === '_index_owner' ? throw new RuntimeException('cannot index the owner') : null,
            'deleteIndex' => static fn (string $collection, string $id): never => throw new RuntimeException("cannot drop {$id}"),
        ]);
        /** @var bool $armed */
        $armed = false;
        $database = $this->intercepting($adapter, update: static function (string $collection, string $id, Document $document) use (&$armed): void {
            if ($armed && $collection === Database::METADATA && $id === 'books' && ! \in_array('library', self::keysOf($document), true)) {
                throw new RuntimeException('the definitions could not be removed');
            }
        });
        $armed = true;

        $error = null;
        $log = StderrCapture::during(function () use ($database, &$error): void {
            try {
                $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'library', twoWayKey: 'owner'));
            } catch (DatabaseException $caught) {
                $error = $caught;
            }
        });

        $this->assertInstanceOf(DatabaseException::class, $error);
        $this->assertSame('Failed to create relationship indexes: cannot index the owner', $error->getMessage());
        $this->assertStringContainsString("Failed to cleanup index '_index_library'", $log);
        $this->assertStringContainsString("Failed to cleanup metadata for relationship 'library'", $log);
    }

    public function testAFailedIndexWhoseRelationshipCleanupFailsIsLogged(): void
    {
        $database = $this->database($this->memory([
            'createIndex' => static fn (string $collection, Index $index): ?bool => $index->key === '_index_owner' ? throw new RuntimeException('cannot index the owner') : null,
            'deleteRelationship' => static fn (): never => throw new RuntimeException('cannot drop the relationship'),
        ]));

        $error = null;
        $log = StderrCapture::during(function () use ($database, &$error): void {
            try {
                $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'library', twoWayKey: 'owner'));
            } catch (DatabaseException $caught) {
                $error = $caught;
            }
        });

        $this->assertInstanceOf(DatabaseException::class, $error);
        $this->assertSame('Failed to create relationship indexes: cannot index the owner', $error->getMessage());
        $this->assertStringContainsString("Failed to cleanup relationship 'library': ", $log);
        $this->assertNotContains('library', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('owner', $this->attributeKeys($database, 'authors'));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAnUpdateWithoutChangesIsAcceptedAndAnUnknownRelationshipIsNotFound(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $before = $this->relationship($database, 'books', 'author');

        $this->assertSame($before->toDocument()->getArrayCopy(), $database->updateRelationship('books', 'author', new Update())->toDocument()->getArrayCopy());
        $this->assertSame($before->toDocument()->getArrayCopy(), $this->relationship($database, 'books', 'author')->toDocument()->getArrayCopy());

        try {
            $database->updateRelationship('books', 'missing', new Update(key: 'other'));
            $this->fail('an unknown relationship cannot be updated');
        } catch (NotFoundException $error) {
            $this->assertSame('Relationship not found', $error->getMessage());
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testRenamingFromTheChildSideOfAOneToManyRenamesItsIndex(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('authors', Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'books', twoWayKey: 'author'));
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));

        $this->assertSame('writer', $database->updateRelationship('books', 'author', new Update(key: 'writer'))->key);

        $this->assertSame(['writer'], $this->indexAttributes($database, 'books', '_index_writer'));
        $this->assertNull($this->index($database, 'books', '_index_author'));
        $this->assertSame(['notes'], \array_map(
            static fn (Document $book): string => $book->getId(),
            $database->find('books', [Query::equal('writer', ['ada'])]),
        ));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testRenamingTheParentKeyFromTheChildSideOfAManyToOneRenamesItsIndex(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));

        $this->assertSame('writer', $database->updateRelationship('authors', 'books', new Update(twoWayKey: 'writer'))->twoWayKey);

        $this->assertSame(['writer'], $this->indexAttributes($database, 'books', '_index_writer'));
        $this->assertNull($this->index($database, 'books', '_index_author'));
        $this->assertSame('writer', $this->relationship($database, 'authors', 'books')->twoWayKey);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAnAdapterThatDoesNotUpdateTheRelationshipRefusesTheUpdate(Closure $adapter): void
    {
        $database = $this->database($this->refusingUpdates($adapter()));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer'));
            $this->fail('an adapter that does not update the relationship must refuse the update');
        } catch (RefusedException $error) {
            $this->assertSame("Failed to update relationship 'author'", $error->getMessage());
            $this->assertNull($error->getPrevious());
        }

        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('writer', $this->attributeKeys($database, 'books'));
    }

    public function testAnUpdateTheAdapterFailsIsWrappedWithItsCause(): void
    {
        $cause = new RuntimeException('the engine failed the rename');
        $database = $this->database($this->memory(['updateRelationship' => static fn (): never => throw $cause]));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer'));
            $this->fail('an update the adapter fails must be reported');
        } catch (DatabaseException $error) {
            $this->assertNotInstanceOf(RefusedException::class, $error);
            $this->assertSame("Failed to update relationship 'author': the engine failed the rename", $error->getMessage());
            $this->assertSame($cause, $error->getPrevious());
        }

        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('writer', $this->attributeKeys($database, 'books'));
    }

    /**
     * @return array<string, array{\Throwable}>
     */
    public static function typedUpdateFailures(): array
    {
        return [
            'not found' => [new NotFoundException('Attribute not found')],
            'duplicate' => [new DuplicateException('Attribute already exists')],
        ];
    }

    #[DataProvider('typedUpdateFailures')]
    public function testATypedUpdateFailureIsTheAdaptersOwn(\Throwable $failure): void
    {
        $database = $this->database($this->memory(['updateRelationship' => static fn (): never => throw $failure]));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer'));
            $this->fail('an update the adapter fails must be reported');
        } catch (\Throwable $error) {
            $this->assertSame($failure, $error);
        }

        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('writer', $this->attributeKeys($database, 'books'));
    }

    public function testARenameTheSchemaAlreadyAppliedIsCompleted(): void
    {
        $adapter = new class (new PDO('sqlite::memory:')) extends SQLite {
            #[\Override]
            public function updateRelationship(string $collection, Relationship $relationship, RelationshipSide $side, Update $update): bool
            {
                parent::updateRelationship($collection, $relationship, $side, $update);

                throw new RuntimeException('the connection dropped after the rename');
            }
        };
        $database = $this->database($adapter);
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));

        $this->assertSame('writer', $database->updateRelationship('books', 'author', new Update(key: 'writer'))->key);

        $this->assertContains('writer', $this->attributeKeys($database, 'books'));
        $this->assertSame('writer', $this->relationship($database, 'authors', 'books')->twoWayKey);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAFailedJunctionIndexRenameRestoresTheJunctionDefinitions(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));
        $junction = $this->junction($database);
        $database->deleteIndex($junction, '_index_writers');

        try {
            $database->updateRelationship('books', 'writers', new Update(key: 'authors_of', twoWayKey: 'written'));
            $this->fail('a rename whose junction index is gone must fail');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to update relationship indexes for 'writers': Index not found", $error->getMessage());
        }

        $this->assertEqualsCanonicalizing(['writers', 'works'], $this->attributeKeys($database, $junction));
        $this->assertContains('writers', $this->attributeKeys($database, 'books'));
        $this->assertContains('works', $this->attributeKeys($database, 'authors'));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testARelationshipWhoseColumnIsGoneIsStillDeleted(Closure $adapter): void
    {
        $inner = $adapter();
        $database = $this->database($this->missingRelationships($inner));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));

        $database->deleteRelationship('books', 'author');

        $this->assertNotContains('author', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('books', $this->attributeKeys($database, 'authors'));
    }

    /**
     * @return array<string, array{Closure(): Adapter, Closure(): bool, class-string<\Throwable>}>
     */
    public static function failedRelationshipDrops(): array
    {
        $refuse = static fn (): bool => false;
        $fail = static fn (): never => throw new RuntimeException('the engine failed the drop');

        return [
            'memory refusal' => [static fn (): Adapter => new Memory(), $refuse, RefusedException::class],
            'memory error' => [static fn (): Adapter => new Memory(), $fail, RuntimeException::class],
            'sqlite refusal' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')), $refuse, RefusedException::class],
            'sqlite error' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')), $fail, RuntimeException::class],
        ];
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  Closure(): bool  $drop
     * @param  class-string<\Throwable>  $expected
     */
    #[DataProvider('failedRelationshipDrops')]
    public function testADropTheAdapterDoesNotMakeKeepsTheRelationshipsIndexes(Closure $adapter, Closure $drop, string $expected): void
    {
        $database = $this->database($this->droppingRelationships($adapter(), $drop));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $schemaIndexes = $this->schemaIndexIds($database, 'books');

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a drop the adapter does not make must fail the delete');
        } catch (\Throwable $error) {
            $this->assertInstanceOf($expected, $error);
        }

        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertContains('books', $this->attributeKeys($database, 'authors'));
        $this->assertSame(['author'], $this->indexAttributes($database, 'books', '_index_author'));
        $this->assertSame($schemaIndexes, $this->schemaIndexIds($database, 'books'));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  Closure(): bool  $drop
     * @param  class-string<\Throwable>  $expected
     */
    #[DataProvider('failedRelationshipDrops')]
    public function testRestoringTheIndexesOfAFailedDropFiresNoIndexEvents(Closure $adapter, Closure $drop, string $expected): void
    {
        $database = $this->database($this->droppingRelationships($adapter(), $drop));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $recorder = new RecordingLifecycle();
        $database->addHook($recorder);

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a drop the adapter does not make must fail the delete');
        } catch (\Throwable $error) {
            $this->assertInstanceOf($expected, $error);
        }

        $this->assertSame([], $recorder->received(Event::IndexCreate), 'The restore fired an index_create with no matching index_delete');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  Closure(): bool  $drop
     * @param  class-string<\Throwable>  $expected
     */
    #[DataProvider('failedRelationshipDrops')]
    public function testADropTheAdapterDoesNotMakeKeepsTheJunctionDefinition(Closure $adapter, Closure $drop, string $expected): void
    {
        $database = $this->database($this->droppingRelationships($adapter(), $drop));
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));
        $junction = $this->junction($database);

        try {
            $database->deleteRelationship('books', 'writers');
            $this->fail('a drop the adapter does not make must fail the delete');
        } catch (\Throwable $error) {
            $this->assertInstanceOf($expected, $error);
        }

        $this->assertContains('writers', $this->attributeKeys($database, 'books'));
        $this->assertEqualsCanonicalizing(['writers', 'works'], $this->attributeKeys($database, $junction));
    }

    /**
     * @return array<string, list<mixed>>
     */
    public static function uniqueRelationshipIndexes(): array
    {
        return self::acrossAdapters([
            'over two relationships' => [['author', 'editor']],
            'over a relationship and a string' => [['author', 'title']],
        ]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  list<string>  $attributes
     */
    #[DataProvider('uniqueRelationshipIndexes')]
    public function testAUniqueIndexOverARelationshipRefusesADuplicate(Closure $adapter, array $attributes): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'editor', twoWayKey: 'edited'));
        $database->createIndex('books', Index::unique(key: 'pair', attributes: $attributes));
        $this->seedAuthors($database);

        foreach ([['notes', 'Notes', 'ada', 'grace'], ['letters', 'Letters', 'ada', 'ada'], ['essays', 'Notes', 'grace', 'grace']] as [$id, $title, $author, $editor]) {
            $database->createDocument('books', new Document([Document::ID => $id, 'title' => $title, 'author' => $author, 'editor' => $editor]));
        }

        $this->assertDuplicateRefused(fn (): Document => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'author' => 'ada', 'editor' => 'grace'])));
    }

    /**
     * @return array<string, list<mixed>>
     */
    public static function indexesWithoutAColumn(): array
    {
        $related = 'Cannot index relationship "%s": its value is stored on the related collection.';
        $junction = 'Cannot index relationship "%s": its value is stored in a junction collection.';
        return self::acrossAdapters([
            'the child of a one-way relationship' => [static fn (Database $database): Index => $database->createIndex('authors', Index::key(key: 'by_books', attributes: ['books'])), \sprintf($related, 'books')],
            'a unique over the child of a one-way relationship' => [static fn (Database $database): Index => $database->createIndex('authors', Index::unique(key: 'name_books', attributes: ['name', 'books'])), \sprintf($related, 'books')],
            'the parent of a many-to-many' => [static fn (Database $database): Index => $database->createIndex('books', Index::key(key: 'by_editors', attributes: ['editors'])), \sprintf($junction, 'editors')],
            'a unique over the child of a many-to-many' => [static fn (Database $database): Index => $database->createIndex('authors', Index::unique(key: 'edited_name', attributes: ['edited', 'name'])), \sprintf($junction, 'edited')],
            'a new collection' => [static fn (Database $database): Collection => $database->createCollection(Collection::create(
                id: 'shelves',
                attributes: [
                    Attribute::string(key: 'label', size: 64),
                    Attribute::relationship('writers', Relationship::manyToMany(relatedCollection: 'authors', twoWayKey: 'shelves'), RelationshipSide::Parent),
                ],
                indexes: [Index::key(key: 'by_writers', attributes: ['label', 'writers'])],
            )), \sprintf($junction, 'writers')],
        ]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  Closure(Database): (Index|Collection)  $create
     */
    #[DataProvider('indexesWithoutAColumn')]
    public function testAnIndexOnARelationshipWithoutAColumnIsRefused(Closure $adapter, Closure $create, string $message): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'books'));
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'editors', twoWayKey: 'edited'));
        $books = $this->indexKeys($database, 'books');
        $authors = $this->indexKeys($database, 'authors');

        try {
            $create($database);
            $this->fail("the index must be refused with: {$message}");
        } catch (IndexException $error) {
            $this->assertSame($message, $error->getMessage());
        }

        $this->assertSame($books, $this->indexKeys($database, 'books'));
        $this->assertSame($authors, $this->indexKeys($database, 'authors'));
        $this->assertNull($database->silent(fn (): ?Collection => $database->findCollection('shelves')), 'a refused collection is not created');
    }

    /**
     * @return array<string, list<mixed>>
     */
    public static function relationshipDeletes(): array
    {
        return self::acrossAdapters([
            'from the parent' => ['books', 'title', 'books', 'author'],
            'from the child' => ['books', 'title', 'authors', 'book'],
            'self-referencing' => ['authors', 'name', 'authors', 'author'],
        ]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('relationshipDeletes')]
    public function testDeletingARelationshipShrinksTheIndexesOfBothSidesAndDropsTheUniqueOnes(Closure $adapter, string $parent, string $other, string $collection, string $key): void
    {
        $database = $this->database($adapter());
        $database->createRelationship($parent, Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex($parent, Index::key(key: 'by_author', attributes: ['author'], orders: [OrderDirection::Desc]));
        $database->createIndex($parent, Index::key(key: 'other_author', attributes: [$other, 'author'], lengths: [32, null], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $database->createIndex($parent, Index::unique(key: 'author_other', attributes: ['author', $other]));
        $database->createIndex('authors', Index::key(key: 'name_book', attributes: ['name', 'book'], orders: [OrderDirection::Asc, OrderDirection::Desc]));
        $database->createIndex('authors', Index::unique(key: 'book_name', attributes: ['book', 'name']));

        $database->deleteRelationship($collection, $key);

        $this->assertNotContains('author', $this->attributeKeys($database, $parent));
        $this->assertNotContains('book', $this->attributeKeys($database, 'authors'));
        $remaining = $parent === 'authors' ? ['authors' => ['other_author', 'name_book']] : ['books' => ['other_author'], 'authors' => ['name_book']];
        foreach ($remaining as $target => $keys) {
            $this->assertSame($keys, $this->indexKeys($database, $target), 'the relationship, emptied and unique indexes are dropped and the rest shrunk in place');
        }
        $shrunk = $this->index($database, $parent, 'other_author');
        $this->assertSame([$other], $shrunk?->attributes);
        $this->assertSame([32], $shrunk->lengths);
        $this->assertSame([OrderDirection::Desc], $shrunk->orders);
        $this->assertSame(['name'], $this->indexAttributes($database, 'authors', 'name_book'));
        if ($database->getAdapter() instanceof SQLite) {
            $this->assertSame([$other], $this->schemaColumns($database, $parent, 'other_author'));
            $this->assertSame(['name'], $this->schemaColumns($database, 'authors', 'name_book'));
            $this->assertNull($this->schemaColumns($database, $parent, 'author_other'));
            $this->assertNull($this->schemaColumns($database, 'authors', 'book_name'));
        }

        foreach ([$parent => $other, 'authors' => 'name'] as $target => $attribute) {
            foreach (['first', 'second'] as $id) {
                $database->createDocument($target, new Document([Document::ID => $id, $attribute => 'Same']));
            }
            $this->assertSame(2, $database->count($target), "no unique index is left on {$target}.{$attribute}");
        }
    }

    /**
     * @return array<string, list<mixed>>
     */
    public static function prunedRelationshipIndexes(): array
    {
        $manyToOne = Relationship::manyToOne(relatedCollection: 'authors', key: 'author');
        return self::acrossAdapters([
            'without orders' => [$manyToOne, [], true],
            'in ascending order' => [$manyToOne, [OrderDirection::Asc, OrderDirection::Asc], true],
            'in descending order' => [$manyToOne, [OrderDirection::Desc, OrderDirection::Asc], false],
            'beside a unique relationship index' => [Relationship::oneToOne(relatedCollection: 'authors', key: 'author'), [], false],
        ]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  list<OrderDirection>  $orders
     */
    #[DataProvider('prunedRelationshipIndexes')]
    public function testAPrunedIndexIdenticalToARelationshipIndexIsDeleted(Closure $adapter, Relationship $relationship, array $orders, bool $identical): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', $relationship);
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'editor', twoWayKey: 'edited'));
        $database->createIndex('books', Index::key(key: 'author_editor', attributes: ['author', 'editor'], orders: $orders));
        $kept = $this->index($database, 'books', '_index_author');

        $database->deleteRelationship('books', 'editor');

        $this->assertSame($identical ? ['_index_author'] : ['_index_author', 'author_editor'], $this->indexKeys($database, 'books'));
        $this->assertSame($kept?->toDocument()->getArrayCopy(), $this->index($database, 'books', '_index_author')?->toDocument()->getArrayCopy(), 'the relationship index is kept as it was');
        $pruned = $this->index($database, 'books', 'author_editor');
        $this->assertSame($identical ? null : ['author'], $pruned?->attributes);
        $this->assertSame($identical ? null : \array_slice($orders, 0, 1), $pruned?->orders);
        if ($database->getAdapter() instanceof SQLite) {
            $this->assertSame($identical ? null : ['author'], $this->schemaColumns($database, 'books', 'author_editor'));
            $this->assertSame(['author'], $this->schemaColumns($database, 'books', '_index_author'));
        }
    }

    /**
     * @return array<string, list<mixed>>
     */
    public static function relationshipRenames(): array
    {
        $manyToOne = Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books');
        $oneToMany = Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'books', twoWayKey: 'author');
        return self::acrossAdapters([
            'the key from the parent' => ['books', $manyToOne, 'books', 'author', new Update(key: 'writer')],
            'the two-way key from the child' => ['books', $manyToOne, 'authors', 'books', new Update(twoWayKey: 'writer')],
            'the two-way key from the parent' => ['authors', $oneToMany, 'authors', 'books', new Update(twoWayKey: 'writer')],
            'the key from the child' => ['authors', $oneToMany, 'books', 'author', new Update(key: 'writer')],
        ]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('relationshipRenames')]
    public function testRenamingARelationshipRenamesItInTheUserIndexes(Closure $adapter, string $owner, Relationship $relationship, string $collection, string $key, Update $update): void
    {
        $database = $this->database($adapter());
        $database->createRelationship($owner, $relationship);
        $database->createIndex('books', Index::unique(key: 'author_title', attributes: ['author', 'title']));
        $this->seedAuthors($database);

        $database->updateRelationship($collection, $key, $update);

        $this->assertSame(['writer', 'title'], $this->indexAttributes($database, 'books', 'author_title'));
        if ($database->getAdapter() instanceof SQLite) {
            $this->assertSame(['writer', 'title'], $this->schemaColumns($database, 'books', 'author_title'));
        }
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'writer' => 'ada']));
        $this->assertDuplicateRefused(fn (): Document => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'writer' => 'ada'])));
    }

    /**
     * @return array<string, list<mixed>>
     */
    public static function selfRelationships(): array
    {
        return self::acrossAdapters([
            'one to one' => [Relationship::oneToOne(relatedCollection: 'nodes', twoWay: true, key: 'next', twoWayKey: 'previous'), ['next' => 'successor', 'previous' => 'predecessor'], ['next', 'previous']],
            'one to many' => [Relationship::oneToMany(relatedCollection: 'nodes', twoWay: true, key: 'children', twoWayKey: 'parent'), ['children' => 'offspring', 'parent' => 'ancestor'], ['parent']],
            'many to one' => [Relationship::manyToOne(relatedCollection: 'nodes', twoWay: true, key: 'parent', twoWayKey: 'children'), ['parent' => 'ancestor', 'children' => 'offspring'], ['parent']],
        ]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  array<string, string>  $renames
     * @param  list<string>  $valued
     */
    #[DataProvider('selfRelationships')]
    public function testASelfRelationshipIsCreatedRenamedAndDeletedWithItsIndexes(Closure $adapter, Relationship $relationship, array $renames, array $valued): void
    {
        $database = $this->database($adapter());
        $database->createCollection(Collection::create(id: 'nodes', attributes: [Attribute::string(key: 'name', size: 64), Attribute::integer(key: 'rank')]));
        $others = ['name', 'rank'];
        [$key, $twoWayKey] = \array_keys($renames);
        [$newKey, $newTwoWayKey] = \array_values($renames);

        $this->assertDuplicateRefused(fn (): Relationship => $database->createRelationship('nodes', $relationship->apply(new Update(key: 'link', twoWayKey: 'link'))));
        $this->assertDuplicateRefused(fn (): Relationship => $database->createRelationship('nodes', Relationship::manyToOne(relatedCollection: 'nodes')));
        $database->createRelationship('nodes', $relationship);
        $this->assertDuplicateRefused(fn (): Relationship => $database->updateRelationship('nodes', $key, new Update(key: 'link', twoWayKey: 'link')));
        $this->assertSame([...$others, $key, $twoWayKey], $this->attributeKeys($database, 'nodes'), 'a refused relationship changes no attribute');
        foreach ($valued as $position => $valuedKey) {
            $this->assertSame([$valuedKey], $this->indexAttributes($database, 'nodes', '_index_'.$valuedKey));
            $database->createIndex('nodes', Index::key(key: 'by_'.$valuedKey, attributes: [$valuedKey, $others[$position]]));
        }

        $database->updateRelationship('nodes', $key, new Update(key: $newKey, twoWayKey: $newTwoWayKey));

        $this->assertSame([...$others, $newKey, $newTwoWayKey], $this->attributeKeys($database, 'nodes'));
        foreach ($valued as $position => $valuedKey) {
            $renamed = $renames[$valuedKey];
            $this->assertSame([$renamed, $others[$position]], $this->indexAttributes($database, 'nodes', 'by_'.$valuedKey));
            $this->assertSame([$renamed], $this->indexAttributes($database, 'nodes', '_index_'.$renamed));
            if ($database->getAdapter() instanceof SQLite) {
                $this->assertSame([$renamed, $others[$position]], $this->schemaColumns($database, 'nodes', 'by_'.$valuedKey));
                $this->assertSame([$renamed], $this->schemaColumns($database, 'nodes', '_index_'.$renamed));
            }
        }

        $database->deleteRelationship('nodes', $newKey);

        $this->assertSame($others, $this->attributeKeys($database, 'nodes'));
        $this->assertSame(\array_map(static fn (string $valuedKey): string => 'by_'.$valuedKey, $valued), $this->indexKeys($database, 'nodes'));
        foreach ($valued as $position => $valuedKey) {
            $this->assertSame([$others[$position]], $this->indexAttributes($database, 'nodes', 'by_'.$valuedKey));
            if ($database->getAdapter() instanceof SQLite) {
                $this->assertSame([$others[$position]], $this->schemaColumns($database, 'nodes', 'by_'.$valuedKey));
            }
        }

        $database->createRelationship('nodes', $relationship);
        $database->deleteCollection('nodes');
        $this->assertNull($database->silent(fn (): ?Collection => $database->findCollection('nodes')));
    }

    /**
     * @return array<string, list<mixed>>
     */
    public static function oneWayFlips(): array
    {
        $child = ['_index_book' => ['book']];
        $selfReferencing = ['_index_author' => ['author'], '_index_book' => ['book']];

        return self::acrossAdapters([
            'from the parent' => ['books', 'books', 'author', new Update(twoWay: false), 'book', $child],
            'from the child' => ['books', 'authors', 'book', new Update(twoWay: false), 'book', $child],
            'from the parent renaming the child key' => ['books', 'books', 'author', new Update(twoWayKey: 'work', twoWay: false), 'work', $child],
            'from the child renaming its key' => ['books', 'authors', 'book', new Update(key: 'work', twoWay: false), 'work', $child],
            'of a self-relationship' => ['authors', 'authors', 'author', new Update(twoWay: false), 'book', $selfReferencing],
            'of a self-relationship renaming the child key' => ['authors', 'authors', 'author', new Update(twoWayKey: 'work', twoWay: false), 'work', $selfReferencing],
        ]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  array<string, list<string>>  $relationshipIndexes
     */
    #[DataProvider('oneWayFlips')]
    public function testAOneWayFlipOfAOneToOneShrinksOrDropsTheChildUserIndexes(Closure $adapter, string $parent, string $collection, string $key, Update $update, string $child, array $relationshipIndexes): void
    {
        $database = $this->database($adapter());
        $database->createRelationship($parent, Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'by_name', attributes: ['name'], orders: [OrderDirection::Desc]));
        $database->createIndex('authors', Index::key(key: 'book_name', attributes: ['book', 'name'], lengths: [null, 32], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $database->createIndex('authors', Index::key(key: 'by_book', attributes: ['book'], orders: [OrderDirection::Desc]));
        $database->createIndex('authors', Index::unique(key: 'name_book', attributes: ['name', 'book']));

        $database->updateRelationship($collection, $key, $update);

        $this->assertFalse($this->relationship($database, $parent, 'author')->twoWay);
        $this->assertFalse($this->relationship($database, 'authors', $child)->twoWay);
        $userIndexes = \array_values(\array_filter($this->indexKeys($database, 'authors'), static fn (string $index): bool => ! \str_starts_with($index, '_index_')));
        $this->assertSame(['by_name', 'book_name'], $userIndexes, 'every user index on the child key is shrunk or dropped in its place');
        $shrunk = $this->index($database, 'authors', 'book_name');
        $this->assertSame(['name'], $shrunk?->attributes);
        $this->assertSame([32], $shrunk->lengths);
        $this->assertSame([OrderDirection::Asc], $shrunk->orders);
        $this->assertSame(['author'], $this->indexAttributes($database, $parent, '_index_author'), 'the parent keeps its relationship index');
        $this->assertSame($relationshipIndexes, $this->relationshipIndexes($database, 'authors'), 'the child keeps its relationship index on the column the flip leaves under its old key');
        if ($database->getAdapter() instanceof SQLite) {
            $this->assertSame($relationshipIndexes, $this->relationshipSchemaIndexes($database, 'authors'));
            $this->assertSame(['name'], $this->schemaColumns($database, 'authors', 'book_name'));
            $this->assertNull($this->schemaColumns($database, 'authors', 'by_book'));
            $this->assertNull($this->schemaColumns($database, 'authors', 'name_book'));
        }

        $this->assertSame(128, $database->updateAttribute('authors', 'name', new AttributeUpdate(size: 128))->size, 'an attribute that shared an index with the child key can be altered');

        try {
            $database->createIndex('authors', Index::key(key: 'by_child', attributes: [$child]));
            $this->fail('the child key of a one-way relationship cannot be indexed');
        } catch (IndexException $error) {
            $this->assertSame("Cannot index relationship \"{$child}\": its value is stored on the related collection.", $error->getMessage());
        }
    }

    /**
     * @return array<string, array{string, int}>
     */
    public static function failedDeletes(): array
    {
        return [
            'rebuilding a pruned index' => ['createIndex', 0],
            'dropping the second pruned index' => ['deleteIndex', 1],
            'dropping the relationship' => ['deleteRelationship', 0],
        ];
    }

    #[DataProvider('failedDeletes')]
    public function testAFailedDeleteLeavesEveryIndexAsItWas(string $method, int $skipped): void
    {
        $failure = new RuntimeException("the engine failed {$method}");
        /** @var bool $armed */
        $armed = false;
        $adapter = new VerdictMemory();
        $adapter->verdicts[$method] = static function () use (&$armed, &$skipped, $failure): ?bool {
            if ($armed && $skipped-- === 0) {
                $armed = false;

                throw $failure;
            }

            return null;
        };
        $database = $this->database($adapter);
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::key(key: 'by_author', attributes: ['author'], orders: [OrderDirection::Desc]));
        $database->createIndex('books', Index::unique(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('books', Index::key(key: 'author_title', attributes: ['author', 'title'], lengths: [null, 32], orders: [OrderDirection::Asc, OrderDirection::Desc]));
        $this->seedAuthors($database);
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Notes', 'author' => 'grace']));
        $indexes = $this->indexDefinitions($database, 'books');
        $armed = true;

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a delete the engine fails must fail');
        } catch (\Throwable $error) {
            $this->assertStringContainsString($failure->getMessage(), $error->getMessage());
        }

        /** @var bool $armed */
        $this->assertFalse($armed, 'the failure was injected');
        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertContains('books', $this->attributeKeys($database, 'authors'));
        $this->assertSame($indexes, $this->indexDefinitions($database, 'books'), 'every index is back as it was, in its place');
        $this->assertDuplicateRefused(fn (): Document => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'author' => 'ada'])));
    }

    public function testAFailedDefinitionWriteOnDeleteKeepsItsErrorWhenTheRollbackFails(): void
    {
        $failure = new RuntimeException('the definitions could not be written');
        /** @var bool $armed */
        $armed = false;
        $adapter = $this->memory([
            'createRelationship' => static function () use (&$armed): ?bool {
                if ($armed) {
                    throw new RuntimeException('the relationship could not be recreated');
                }

                return null;
            },
        ]);
        $database = $this->intercepting($adapter, update: static function (string $collection, string $id, Document $document) use (&$armed, $failure): void {
            if ($armed && $collection === Database::METADATA && $id === 'books' && ! \in_array('writers', self::keysOf($document), true)) {
                throw $failure;
            }
        }, create: static function (string $collection) use (&$armed): void {
            if ($armed && $collection === Database::METADATA) {
                throw new RuntimeException('the junction definition could not be restored');
            }
        });
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));
        $armed = true;

        try {
            $database->deleteRelationship('books', 'writers');
            $this->fail('a failed definition write must fail the delete');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to persist metadata after retries for relationship deletion 'writers': the definitions could not be written", $error->getMessage());
            $this->assertSame($failure, $error->getPrevious());
        }

        /** @var bool $armed */
        $armed = false;
        $this->assertContains('writers', $this->attributeKeys($database, 'books'));
    }

    public function testAFailedDefinitionWriteOnDeleteReportsTheIndexesItCannotRestore(): void
    {
        $failure = new RuntimeException('the definitions could not be written');
        /** @var bool $armed */
        $armed = false;
        $adapter = $this->memory([
            'createIndex' => static function (string $collection, Index $index) use (&$armed): ?bool {
                if ($armed) {
                    throw new RuntimeException('the index could not be restored');
                }

                return null;
            },
        ]);
        $database = $this->intercepting($adapter, update: static function (string $collection, string $id, Document $document) use (&$armed, $failure): void {
            if ($armed && $collection === Database::METADATA && $id === 'books' && ! \in_array('author', self::keysOf($document), true)) {
                throw $failure;
            }
        });
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $armed = true;

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a failed definition write must fail the delete');
        } catch (DatabaseException $error) {
            $metadata = "Failed to persist metadata after retries for relationship deletion 'author': the definitions could not be written";
            $this->assertSame("Failed to restore the indexes of 'books' (rollback incomplete): the index could not be restored | Cause: {$metadata}", $error->getMessage());
            $this->assertInstanceOf(DatabaseException::class, $error->getPrevious());
            $this->assertSame($metadata, $error->getPrevious()->getMessage());
            $this->assertSame($failure, $error->getPrevious()->getPrevious());
        }

        /** @var bool $armed */
        $armed = false;
        $this->assertContains('author', $this->attributeKeys($database, 'books'));
    }

    public function testAFailedJunctionPurgeWhoseSchemaRenameCannotBeReversedIsAnIncompleteRollback(): void
    {
        $renames = [];
        $adapter = $this->memory([
            'updateRelationship' => static function (Relationship $relationship, ?string $newKey) use (&$renames): ?bool {
                $renames[] = "{$relationship->key}->{$newKey}";

                return \count($renames) > 1 ? throw new RuntimeException('the schema rename could not be reversed') : null;
            },
        ]);
        $failure = new RuntimeException('the junction cache could not be purged');
        $database = new class ($adapter, new Cache(new None()), $failure) extends Database {
            public bool $armed = false;

            private int $junctionPurges = 0;

            public function __construct(Adapter $adapter, Cache $cache, private readonly RuntimeException $failure)
            {
                parent::__construct($adapter, $cache);
            }

            #[\Override]
            public function purgeCachedCollection(string $collection): void
            {
                if ($this->armed && \str_starts_with($collection, '_') && \in_array(++$this->junctionPurges, [3, 4, 5], true)) {
                    throw $this->failure;
                }

                parent::purgeCachedCollection($collection);
            }

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($this->armed && $collection === self::METADATA && $id === 'books' && RelationshipSchemaTest::replacedAttribute($this, $id, $document) === 'authors_of') {
                    throw new RuntimeException('the definition could not be restored');
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->prepare($database);
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));
        $junction = $this->junction($database);
        $database->armed = true;

        try {
            $database->updateRelationship('books', 'writers', new Update(key: 'authors_of', twoWayKey: 'written'));
            $this->fail('a failed junction purge must fail the rename');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to restore relationship 'writers' (rollback incomplete): the schema rename could not be reversed | Cause: the junction cache could not be purged", $error->getMessage());
            $this->assertSame($failure, $error->getPrevious());
        }

        $database->armed = false;
        $this->assertSame(['writers->authors_of', 'authors_of->writers'], $renames, 'the schema rename is undone once, and its failure is reported with the purge failure as its cause');
        $this->assertEqualsCanonicalizing(['writers', 'works'], $this->attributeKeys($database, $junction));
        $this->assertContains('works', $this->attributeKeys($database, 'authors'));
        $this->assertNotContains('written', $this->attributeKeys($database, 'authors'));
        $this->assertContains('authors_of', $this->attributeKeys($database, 'books'), 'the one restore that failed leaves its definition; the others still run');
    }

    public function testAFailedJunctionIndexRenameIsAnIncompleteRollbackWhenEveryRollbackStepFails(): void
    {
        $renames = [];
        $adapter = $this->memory([
            'updateRelationship' => static function (Relationship $relationship, ?string $newKey) use (&$renames): ?bool {
                $renames[] = "{$relationship->key}->{$newKey}";

                return \count($renames) > 1 ? throw new RuntimeException('the schema rename could not be reversed') : null;
            },
        ]);
        $database = new class ($adapter, new Cache(new None())) extends Database {
            public bool $armed = false;

            /** @var list<string> */
            public array $rollbacks = [];

            #[\Override]
            public function renameIndex(string $collection, string $old, string $new): void
            {
                if ($this->armed && $new === '_index_writers') {
                    $this->rollbacks[] = "index {$old}->{$new}";

                    throw new RuntimeException('the index rename could not be reversed');
                }

                parent::renameIndex($collection, $old, $new);
            }

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                $replaced = $this->armed && $collection === self::METADATA ? RelationshipSchemaTest::replacedAttribute($this, $id, $document) : null;
                if ($replaced !== null && \in_array($replaced, ['authors_of', 'written'], true)) {
                    $step = (\str_starts_with($id, '_') ? 'junction' : $id).' '.$replaced;
                    if (\end($this->rollbacks) !== $step) {
                        $this->rollbacks[] = $step;
                    }

                    throw new RuntimeException('the definition could not be restored');
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->prepare($database);
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'writers', twoWayKey: 'works'));
        $database->deleteIndex($this->junction($database), '_index_works');
        $database->armed = true;

        try {
            $database->updateRelationship('books', 'writers', new Update(key: 'authors_of', twoWayKey: 'written'));
            $this->fail('a rename whose second junction index is gone must fail');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to restore relationship 'writers' (rollback incomplete): the schema rename could not be reversed | Cause: Index not found", $error->getMessage());
            $this->assertInstanceOf(NotFoundException::class, $error->getPrevious());
        }

        $this->assertSame(['writers->authors_of', 'authors_of->writers'], $renames);
        $this->assertSame([
            'index _index_authors_of->_index_writers',
            'books authors_of',
            'authors written',
            'junction authors_of',
            'junction written',
        ], $database->rollbacks, 'every rollback step runs although each one fails');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUserIndexWithTheRelationshipPrefixFollowsARename(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::key(key: '_index_custom', attributes: ['author', 'title']));

        $database->updateRelationship('books', 'author', new Update(key: 'writer'));

        $this->assertSame(['writer', 'title'], $this->indexAttributes($database, 'books', '_index_custom'));
        $this->assertSame(['writer'], $this->indexAttributes($database, 'books', '_index_writer'));

        $database->deleteRelationship('books', 'writer');
        $this->assertNotContains('writer', $this->attributeKeys($database, 'books'));
    }

    public function testAFailedRereadOnDeleteRestoresTheShrunkIndexes(): void
    {
        $failure = new RuntimeException('the definition could not be reread');
        /** @var bool $armed */
        $armed = false;
        $adapter = new VerdictMemory();
        $database = new class ($adapter, new Cache(new None()), $failure) extends Database {
            public bool $armed = false;

            public function __construct(Adapter $adapter, Cache $cache, private readonly RuntimeException $failure)
            {
                parent::__construct($adapter, $cache);
            }

            #[\Override]
            public function getCollection(string $collection): Collection
            {
                if ($this->armed && $collection === 'books') {
                    $this->armed = false;

                    throw $this->failure;
                }

                return parent::getCollection($collection);
            }
        };
        $adapter->verdicts['deleteIndex'] = static function () use (&$armed, $database): ?bool {
            if ($armed) {
                $armed = false;
                $database->armed = true;
            }

            return null;
        };
        $this->prepare($database);
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::unique(key: 'title_author', attributes: ['title', 'author']));
        $this->seedAuthors($database);
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Notes', 'author' => 'grace']));
        $indexes = $this->indexDefinitions($database, 'books');
        $armed = true;

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a delete whose reread fails must fail');
        } catch (\Throwable $error) {
            $this->assertSame($failure, $error);
        }

        /** @var bool $armed */
        $this->assertFalse($armed, 'an index was dropped before the reread');
        $this->assertFalse($database->armed, 'the reread failed');
        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertContains('books', $this->attributeKeys($database, 'authors'));
        $this->assertSame($indexes, $this->indexDefinitions($database, 'books'));
        $this->assertDuplicateRefused(fn (): Document => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'author' => 'ada'])));
    }

    /**
     * @return list<string>
     */
    private function schemaIndexIds(Database $database, string $collection): array
    {
        $ids = \array_map(static fn (SchemaIndex $index): string => $index->name, $database->getSchemaIndexes($collection));
        \sort($ids);

        return $ids;
    }

    /**
     * @return list<string>|null
     */
    private function schemaColumns(Database $database, string $collection, string $key): ?array
    {
        foreach ($database->getSchemaIndexes($collection) as $index) {
            if ($index->name === $key) {
                return $index->columns;
            }
        }

        return null;
    }

    /**
     * @return array<string, list<string>>
     */
    private function relationshipIndexes(Database $database, string $collection): array
    {
        $indexes = [];
        foreach ($database->getCollection($collection)->indexes() as $index) {
            if (\str_starts_with($index->key, Index::RELATIONSHIP_PREFIX)) {
                $indexes[$index->key] = $index->attributes;
            }
        }
        \ksort($indexes);

        return $indexes;
    }

    /**
     * @return array<string, list<string>>
     */
    private function relationshipSchemaIndexes(Database $database, string $collection): array
    {
        $indexes = [];
        foreach ($database->getSchemaIndexes($collection) as $index) {
            if (\str_starts_with($index->name, Index::RELATIONSHIP_PREFIX)) {
                $indexes[$index->name] = $index->columns;
            }
        }
        \ksort($indexes);

        return $indexes;
    }

    /**
     * @return list<array<string, mixed>>
     */
    private function indexDefinitions(Database $database, string $collection): array
    {
        return \array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $database->getCollection($collection)->indexes());
    }

    private function seedAuthors(Database $database): void
    {
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('authors', new Document([Document::ID => 'grace', 'name' => 'Grace']));
    }

    private function assertDuplicateRefused(Closure $change): void
    {
        try {
            $change();
            $this->fail('a duplicate must be refused');
        } catch (\Throwable $error) {
            $this->assertInstanceOf(DuplicateException::class, $error, 'the refusal is a duplicate, got '.$error::class.': '.$error->getMessage());
        }
    }

    /**
     * @param  array<string, list<mixed>>  $rows
     * @return array<string, list<mixed>>
     */
    private static function acrossAdapters(array $rows): array
    {
        $cases = [];
        foreach (self::adapters() as $name => [$adapter]) {
            foreach ($rows as $row => $arguments) {
                $cases["{$name} {$row}"] = [$adapter, ...$arguments];
            }
        }

        return $cases;
    }

    /**
     * @return list<string>
     */
    private function attributeKeys(Database $database, string $collection): array
    {
        return \array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            $this->attributes($database, $collection),
        );
    }

    private function relationship(Database $database, string $collection, string $key): Relationship
    {
        foreach ($this->attributes($database, $collection) as $attribute) {
            if ($attribute->key === $key && $attribute->relationship !== null) {
                return $attribute->relationship;
            }
        }

        $this->fail("{$collection} has no relationship {$key}");
    }

    /**
     * The key of the one stored attribute $definition replaces in the stored definition of $collection, or null when
     * the write adds, removes or changes no attribute.
     */
    public static function replacedAttribute(Database $database, string $collection, Document $definition): ?string
    {
        $stored = self::attributeDefinitions($database->silent(fn (): Document => $database->getDocument(Database::METADATA, $collection)));
        $written = self::attributeDefinitions($definition);

        if (\count($stored) !== \count($written)) {
            return null;
        }

        foreach ($stored as $key => $attribute) {
            if (($written[$key] ?? null) !== $attribute) {
                return $key;
            }
        }

        return null;
    }

    /**
     * @return array<string, array<string, mixed>>
     */
    private static function attributeDefinitions(Document $definition): array
    {
        $definitions = [];
        foreach (Collection::fromDocument($definition)->attributes() as $attribute) {
            $definitions[$attribute->key] = $attribute->toDocument()->getArrayCopy();
        }

        return $definitions;
    }

    /**
     * @return list<Attribute>
     */
    private function attributes(Database $database, string $collection): array
    {
        return $database->getCollection($collection)->attributes();
    }

    private function database(Adapter $adapter): Database
    {
        return $this->prepare(new Database($adapter, new Cache(new None())));
    }

    private function prepare(Database $database): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database
            ->setAuthorization($authorization)
            ->setDatabase('relationship_schema')
            ->setNamespace('relationship_schema_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $permissions = [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64)], permissions: $permissions));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: $permissions));

        return $database;
    }

    /**
     * @param  array<string, Closure>  $overrides
     */
    private function memory(array $overrides): Memory
    {
        return new class ($overrides) extends Memory {
            /**
             * @param  array<string, Closure>  $overrides
             */
            public function __construct(private readonly array $overrides)
            {
                parent::__construct();
            }

            #[\Override]
            public function createRelationship(string $collection, Relationship $relationship): bool
            {
                return $this->intercept(__FUNCTION__, [$relationship]) ?? parent::createRelationship($collection, $relationship);
            }

            #[\Override]
            public function updateRelationship(string $collection, Relationship $relationship, RelationshipSide $side, Update $update): bool
            {
                return $this->intercept(__FUNCTION__, [$relationship, $update->key, $update->twoWayKey, $update->twoWay]) ?? parent::updateRelationship($collection, $relationship, $side, $update);
            }

            #[\Override]
            public function deleteRelationship(string $collection, Relationship $relationship, RelationshipSide $side): bool
            {
                return $this->intercept(__FUNCTION__, [$relationship]) ?? parent::deleteRelationship($collection, $relationship, $side);
            }

            #[\Override]
            public function deleteCollection(string $id): bool
            {
                if (! \str_starts_with($id, '_')) {
                    return parent::deleteCollection($id);
                }

                return $this->intercept(__FUNCTION__, [$id]) ?? parent::deleteCollection($id);
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
            {
                return $this->intercept(__FUNCTION__, [$collection, $index]) ?? parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
            }

            #[\Override]
            public function deleteIndex(string $collection, string $id): bool
            {
                return $this->intercept(__FUNCTION__, [$collection, $id]) ?? parent::deleteIndex($collection, $id);
            }

            /**
             * @param  list<mixed>  $arguments
             */
            private function intercept(string $method, array $arguments): ?bool
            {
                $override = $this->overrides[$method] ?? null;
                $result = $override === null ? null : $override(...$arguments);

                return \is_bool($result) ? $result : null;
            }
        };
    }

    /**
     * @param  (Closure(string, string, Document): void)|null  $update
     * @param  (Closure(string, string): void)|null  $attributeMeta
     * @param  (Closure(string): void)|null  $create
     */
    private function intercepting(Adapter $adapter, ?Closure $update = null, ?Closure $attributeMeta = null, ?Closure $create = null): Database
    {
        $database = new class ($adapter, new Cache(new None()), $update, $attributeMeta, $create) extends Database {
            public function __construct(
                Adapter $adapter,
                Cache $cache,
                private readonly ?Closure $update,
                private readonly ?Closure $attributeMeta,
                private readonly ?Closure $create,
            ) {
                parent::__construct($adapter, $cache);
            }

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($this->update !== null) {
                    ($this->update)($collection, $id, $document);
                }

                $attributeMeta = $this->attributeMeta;
                $replaced = $attributeMeta === null || $collection !== self::METADATA ? null : RelationshipSchemaTest::replacedAttribute($this, $id, $document);
                if ($attributeMeta !== null && $replaced !== null) {
                    $attributeMeta($id, $replaced);
                }

                return parent::updateDocument($collection, $id, $document);
            }

            #[\Override]
            public function createDocument(string $collection, Document $document): Document
            {
                if ($this->create !== null) {
                    ($this->create)($collection);
                }

                return parent::createDocument($collection, $document);
            }
        };

        return $this->prepare($database);
    }

    private function index(Database $database, string $collection, string $key): ?Index
    {
        foreach ($database->getCollection($collection)->indexes() as $index) {
            if ($index->key === $key) {
                return $index;
            }
        }

        return null;
    }

    /**
     * @return array<string>
     */
    private function indexAttributes(Database $database, string $collection, string $key): array
    {
        $index = $this->index($database, $collection, $key);
        $this->assertNotNull($index, "{$collection} has no index {$key}");

        return $index->attributes;
    }

    /**
     * @return list<string>
     */
    private function indexKeys(Database $database, string $collection): array
    {
        return \array_map(static fn (Index $index): string => $index->key, $database->getCollection($collection)->indexes());
    }

    /**
     * @return list<string>
     */
    private static function keysOf(Document $document): array
    {
        /** @var array<Document|array<string, mixed>> $attributes */
        $attributes = $document->getAttribute('attributes', []);
        $keys = [];
        foreach ($attributes as $attribute) {
            $key = $attribute instanceof Document ? $attribute->getAttribute('key', $attribute->getId()) : ($attribute['key'] ?? $attribute[Document::ID] ?? '');
            $keys[] = \is_string($key) ? $key : '';
        }

        return $keys;
    }

    private function junction(Database $database): string
    {
        return '_'.$database->getCollection('books')->getSequence().'_'.$database->getCollection('authors')->getSequence();
    }

    /**
     * @param  Closure(): bool  $drop
     */
    private function droppingRelationships(Adapter $adapter, Closure $drop): Adapter
    {
        if ($adapter instanceof SQLite) {
            return new class (new PDO('sqlite::memory:'), $drop) extends SQLite {
                /**
                 * @param  Closure(): bool  $drop
                 */
                public function __construct(PDO $pdo, private readonly Closure $drop)
                {
                    parent::__construct($pdo);
                }

                #[\Override]
                public function deleteRelationship(string $collection, Relationship $relationship, RelationshipSide $side): bool
                {
                    return ($this->drop)();
                }
            };
        }

        return $this->memory(['deleteRelationship' => $drop]);
    }

    private function refusingUpdates(Adapter $adapter): Adapter
    {
        if ($adapter instanceof SQLite) {
            return new class (new PDO('sqlite::memory:')) extends SQLite {
                #[\Override]
                public function updateRelationship(string $collection, Relationship $relationship, RelationshipSide $side, Update $update): bool
                {
                    return false;
                }
            };
        }

        return $this->memory(['updateRelationship' => static fn (): bool => false]);
    }

    private function missingRelationships(Adapter $adapter): Adapter
    {
        if ($adapter instanceof SQLite) {
            return new class (new PDO('sqlite::memory:')) extends SQLite {
                #[\Override]
                public function deleteRelationship(string $collection, Relationship $relationship, RelationshipSide $side): bool
                {
                    throw new NotFoundException('Relationship not found in the schema');
                }
            };
        }

        return $this->memory(['deleteRelationship' => static fn (): never => throw new NotFoundException('Relationship not found in the schema')]);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testFlippingASelfRelationshipOneWayWhileRenamingItRebuildsItsIndexUnderTheNewKey(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'books', key: 'sequel', twoWay: true, twoWayKey: 'prequel'));
        $database->createIndex('books', Index::key(key: 'series', attributes: ['sequel', 'prequel']));

        $database->updateRelationship('books', 'sequel', new Update(key: 'next', twoWay: false));

        $this->assertSame(['next'], $this->indexAttributes($database, 'books', 'series'));
        $this->assertSame(['next'], $this->indexAttributes($database, 'books', '_index_next'));
        $this->assertSame(['prequel'], $this->indexAttributes($database, 'books', '_index_prequel'));
        if ($database->getAdapter() instanceof SQLite) {
            $this->assertSame(['next'], $this->schemaColumns($database, 'books', 'series'));
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAOneWayFlipTheAdapterRefusesToRenameKeepsTheChildIndexes(Closure $adapter): void
    {
        $database = $this->database($this->refusingUpdates($adapter()));
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', key: 'author', twoWay: true, twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'name_book', attributes: ['name', 'book']));
        $indexes = $this->indexDefinitions($database, 'authors');
        $schemaIndexes = $this->schemaIndexIds($database, 'authors');

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer', twoWay: false));
            $this->fail('a rename the adapter refuses must fail the flip');
        } catch (RefusedException $error) {
            $this->assertSame("Failed to update relationship 'author'", $error->getMessage());
        }

        $this->assertTrue($this->relationship($database, 'authors', 'book')->twoWay);
        $this->assertSame($indexes, $this->indexDefinitions($database, 'authors'));
        $this->assertSame($schemaIndexes, $this->schemaIndexIds($database, 'authors'));
    }

    public function testAOneWayFlipWhoseFailedRenameCannotBeInspectedRestoresTheChildIndexes(): void
    {
        $cause = new RuntimeException('the engine failed the rename');
        $adapter = new class (new PDO('sqlite::memory:'), $cause) extends SQLite {
            private bool $unreadable = false;

            public function __construct(PDO $pdo, private readonly RuntimeException $cause)
            {
                parent::__construct($pdo);
            }

            #[\Override]
            public function updateRelationship(string $collection, Relationship $relationship, RelationshipSide $side, Update $update): bool
            {
                $this->unreadable = true;

                throw $this->cause;
            }

            #[\Override]
            public function getSchemaAttributes(string $collection): array
            {
                if ($this->unreadable) {
                    $this->unreadable = false;

                    throw new RuntimeException('the schema could not be read');
                }

                return parent::getSchemaAttributes($collection);
            }
        };
        $database = $this->database($adapter);
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', key: 'author', twoWay: true, twoWayKey: 'book'));
        $database->createIndex('authors', Index::unique(key: 'unique_name_book', attributes: ['name', 'book']));
        $indexes = $this->indexDefinitions($database, 'authors');
        $schemaIndexes = $this->schemaIndexIds($database, 'authors');

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer', twoWay: false));
            $this->fail('a rename the adapter fails must fail the flip');
        } catch (DatabaseException $error) {
            $this->assertNotInstanceOf(RefusedException::class, $error);
            $this->assertSame("Failed to update relationship 'author': the engine failed the rename", $error->getMessage());
            $this->assertSame($cause, $error->getPrevious());
        }

        $this->assertTrue($this->relationship($database, 'authors', 'book')->twoWay);
        $this->assertSame($indexes, $this->indexDefinitions($database, 'authors'));
        $this->assertSame($schemaIndexes, $this->schemaIndexIds($database, 'authors'));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testATwoWayKeyFlippedOneWayAndBackCanBeRenamed(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', key: 'author', twoWay: true, twoWayKey: 'book'));
        $database->updateRelationship('books', 'author', new Update(twoWay: false));
        $database->updateRelationship('books', 'author', new Update(twoWay: true));

        $database->updateRelationship('books', 'author', new Update(twoWayKey: 'x'));

        $this->assertSame('x', $this->relationship($database, 'books', 'author')->twoWayKey);
        $this->assertSame(['x'], $this->indexAttributes($database, 'authors', '_index_x'));
        $this->assertNull($this->index($database, 'authors', '_index_book'));
    }

    /**
     * @return array<string, array{Closure(): Adapter, list<Relationship>, RelationshipSide}>
     */
    public static function collectionCascades(): array
    {
        $cases = [];
        foreach (self::adapters() as $adapterName => [$adapter]) {
            foreach (RelationshipSide::cases() as $deleted) {
                foreach (RelationshipType::cases() as $type) {
                    foreach ([true, false] as $twoWay) {
                        $direction = $twoWay ? 'two way' : 'one way';
                        $cases["{$adapterName} {$type->value} {$direction} deleting the {$deleted->value}"] = [$adapter, [self::cascading($type, $twoWay, 'author', 'works')], $deleted];
                    }
                }
                $cases["{$adapterName} two relationships into one collection deleting the {$deleted->value}"] = [$adapter, [
                    self::cascading(RelationshipType::ManyToOne, true, 'writer', 'written'),
                    self::cascading(RelationshipType::ManyToOne, true, 'editor', 'edited'),
                ], $deleted];
            }
        }

        return $cases;
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  list<Relationship>  $relationships
     */
    #[DataProvider('collectionCascades')]
    public function testDeletingACollectionRemovesItsRelationshipsAndShrinksTheRelatedIndexes(Closure $adapter, array $relationships, RelationshipSide $deleted): void
    {
        $database = $this->database($adapter());
        $database->createAttribute('books', Attribute::integer(key: 'pages'));
        $database->createAttribute('authors', Attribute::integer(key: 'born'));
        foreach ($relationships as $relationship) {
            $database->createRelationship('books', $relationship);
        }
        [$deletedCollection, $survivor, $side, $first, $second] = $deleted === RelationshipSide::Parent
            ? ['books', 'authors', RelationshipSide::Child, 'name', 'born']
            : ['authors', 'books', RelationshipSide::Parent, 'title', 'pages'];
        $keys = \array_values(\array_map(
            static fn (Relationship $relationship): string => (string) ($side === RelationshipSide::Parent ? $relationship->key : $relationship->twoWayKey),
            \array_filter($relationships, static fn (Relationship $relationship): bool => $relationship->hasColumn($side)),
        ));
        if ($keys !== []) {
            $database->createIndex($survivor, Index::key(key: 'with_relationship', attributes: [...$keys, $second], orders: [...\array_fill(0, \count($keys), OrderDirection::Desc), OrderDirection::Asc]));
        }
        $database->createIndex($survivor, Index::key(key: 'by_first', attributes: [$first]));
        if ($keys !== []) {
            $database->createIndex($survivor, Index::unique(key: 'unique_relationship', attributes: [$first, ...$keys], lengths: \array_pad([32], \count($keys) + 1, null)));
        }

        $database->deleteCollection($deletedCollection);

        $collections = $database->getAuthorization()->skip(fn (): array => $database->listCollections(100));
        $this->assertSame([$survivor], \array_map(static fn (Collection $collection): string => $collection->getId(), $collections), 'the deleted collection and any junction are gone');
        $this->assertSame([$first, $second], $this->attributeKeys($database, $survivor), 'the survivor keeps no relationship attribute');
        $this->assertSame($keys === [] ? ['by_first'] : ['with_relationship', 'by_first'], $this->indexKeys($database, $survivor), 'relationship and unique indexes over a removed key are deleted');
        $this->assertSame([$first], $this->indexAttributes($database, $survivor, 'by_first'));

        if ($keys !== []) {
            $shrunk = $this->index($database, $survivor, 'with_relationship');
            $this->assertSame([$second], $shrunk?->attributes);
            $this->assertSame([OrderDirection::Asc], $shrunk->orders, 'the order of the remaining attribute is kept');
        }

        if ($database->getAdapter() instanceof SQLite) {
            $this->assertSame($keys === [] ? ['by_first'] : ['by_first', 'with_relationship'], \array_values(\array_filter($this->schemaIndexIds($database, $survivor), static fn (string $id): bool => ! \str_starts_with($id, '_'))), 'the engine holds only the kept indexes');
            $this->assertSame($keys === [] ? null : [$second], $this->schemaColumns($database, $survivor, 'with_relationship'));
        }
    }

    /**
     * @return array<string, array{Closure(): Adapter, Relationship, string}>
     */
    public static function selfReferencingCollections(): array
    {
        $relationships = [
            'one to one' => [Relationship::oneToOne(relatedCollection: 'books', twoWay: true, key: 'next', twoWayKey: 'previous'), 'next'],
            'one to many' => [Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'children', twoWayKey: 'parent'), 'parent'],
            'many to one' => [Relationship::manyToOne(relatedCollection: 'books', twoWay: true, key: 'parent', twoWayKey: 'children'), 'parent'],
        ];

        $cases = [];
        foreach (self::adapters() as $adapterName => [$adapter]) {
            foreach ($relationships as $relationshipName => [$relationship, $valued]) {
                $cases["{$adapterName} {$relationshipName}"] = [$adapter, $relationship, $valued];
            }
        }

        return $cases;
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('selfReferencingCollections')]
    public function testDeletingASelfReferencingCollectionShrinksOnlyTheOtherCollection(Closure $adapter, Relationship $relationship, string $valued): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', $relationship);
        $database->createRelationship('books', Relationship::oneToMany(relatedCollection: 'authors', twoWay: true, key: 'authors', twoWayKey: 'book'));
        $database->createIndex('books', Index::unique(key: 'link_title', attributes: [$valued, 'title']));
        $database->createIndex('authors', Index::key(key: 'book_name', attributes: ['book', 'name']));
        $database->createDocument('books', new Document([Document::ID => 'root', 'title' => 'Root']));
        $database->createDocument('books', new Document([Document::ID => 'middle', 'title' => 'Same', $valued => 'root']));
        $database->createDocument('books', new Document([Document::ID => 'leaf', 'title' => 'Same', $valued => 'middle']));
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada', 'book' => 'leaf']));

        $database->deleteCollection('books');

        $this->assertNull($database->silent(fn (): ?Collection => $database->findCollection('books')), 'the indexes of the deleted collection are never rebuilt into a duplicate');
        $this->assertSame(['name'], $this->attributeKeys($database, 'authors'));
        $this->assertSame(['book_name'], $this->indexKeys($database, 'authors'));
        $this->assertSame(['name'], $this->indexAttributes($database, 'authors', 'book_name'));
        $this->assertSame(1, $database->count('authors'), 'the related documents are kept');

        if ($database->getAdapter() instanceof SQLite) {
            $this->assertSame(['name'], $this->schemaColumns($database, 'authors', 'book_name'));
            $this->assertNull($this->schemaColumns($database, 'authors', '_index_book'));
        }
    }

    private static function cascading(RelationshipType $type, bool $twoWay, string $key, string $twoWayKey): Relationship
    {
        return match ($type) {
            RelationshipType::OneToOne => Relationship::oneToOne(relatedCollection: 'authors', key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
            RelationshipType::OneToMany => Relationship::oneToMany(relatedCollection: 'authors', key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
            RelationshipType::ManyToOne => Relationship::manyToOne(relatedCollection: 'authors', key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
            RelationshipType::ManyToMany => Relationship::manyToMany(relatedCollection: 'authors', key: $key, twoWay: $twoWay, twoWayKey: $twoWayKey),
        };
    }
}
