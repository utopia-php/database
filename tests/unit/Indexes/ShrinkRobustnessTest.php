<?php

namespace Tests\Unit\Indexes;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\Storage;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;

final class ShrinkRobustnessTest extends TestCase
{
    public const string COLLECTION = 'people';

    /**
     * @return array<string, array{Closure(): Adapter, bool}>
     */
    public static function adapters(): array
    {
        return [
            'memory' => [static fn (): Adapter => new Memory(), false],
            'sqlite' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')), false],
            'sqlite shared tables' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')), true],
        ];
    }

    public function testAnIndexThatCannotBeRestoredAfterAFailedAttributeDeleteIsReported(): void
    {
        $adapter = new RefusingMemory('pair');
        $database = $this->database($adapter, false, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'x', size: 64),
        ], [Index::key(key: 'pair', attributes: ['a', 'x'])]);
        $adapter->armed = true;

        try {
            $database->deleteAttribute(self::COLLECTION, 'x');
            $this->fail('a delete whose index cannot be restored must fail');
        } catch (Throwable $error) {
            $this->assertSame(DatabaseException::class, $error::class, 'an incomplete rollback is not reported as the shrink failure alone: '.$error->getMessage());
            $this->assertStringContainsString("attribute deletion 'x'", $error->getMessage());
            $this->assertStringContainsString("'pair' on '".self::COLLECTION."'", $error->getMessage());
            $this->assertStringContainsString('rollback incomplete', $error->getMessage());
            $this->assertSame(RefusingMemory::MESSAGE, $error->getPrevious()?->getMessage(), 'the failure that started the rollback is kept');
        }
    }

    public function testAnIndexThatCannotBeRestoredAfterAFailedRelationshipDeleteIsReported(): void
    {
        $adapter = new RefusingMemory('title_author');
        $database = $this->database($adapter, false, [Attribute::string(key: 'title', size: 64)], []);
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));
        $database->createRelationship(self::COLLECTION, Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex(self::COLLECTION, Index::key(key: 'title_author', attributes: ['title', 'author']));
        $adapter->armed = true;

        try {
            $database->deleteRelationship(self::COLLECTION, 'author');
            $this->fail('a delete whose index cannot be restored must fail');
        } catch (Throwable $error) {
            $this->assertSame(DatabaseException::class, $error::class, 'an incomplete rollback is not reported as the shrink failure alone: '.$error->getMessage());
            $this->assertStringContainsString("relationship deletion 'author'", $error->getMessage());
            $this->assertStringContainsString("'title_author' on '".self::COLLECTION."'", $error->getMessage());
            $this->assertStringContainsString('rollback incomplete', $error->getMessage());
            $this->assertSame(RefusingMemory::MESSAGE, $error->getPrevious()?->getMessage(), 'the failure that started the rollback is kept');
        }
    }

    public function testAnIndexThatCannotBeRestoredAfterAFailedMetadataWriteIsReported(): void
    {
        $failure = new RuntimeException('the definition could not be written');
        $adapter = new RefusingMemory('pair', 2);
        $database = new class ($adapter, new Cache(new None()), $failure) extends Database {
            public bool $armed = false;

            public function __construct(Adapter $adapter, Cache $cache, private readonly RuntimeException $failure)
            {
                parent::__construct($adapter, $cache);
            }

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($this->armed && $collection === self::METADATA && ! \in_array('x', ShrinkRobustnessTest::attributesOf($document), true)) {
                    throw $this->failure;
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->prepare($database, false, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'x', size: 64),
        ], [Index::unique(key: 'pair', attributes: ['a', 'x'])]);
        $database->armed = true;
        $adapter->armed = true;

        try {
            $database->deleteAttribute(self::COLLECTION, 'x');
            $this->fail('a failed metadata write must fail the delete');
        } catch (DatabaseException $error) {
            $this->assertSame($failure, $error->getPrevious(), 'the metadata failure is kept');
            $this->assertStringContainsString("'pair' on '".self::COLLECTION."'", $error->getMessage(), 'the index left unrestored is named');
            $this->assertStringContainsString('rollback incomplete', $error->getMessage());
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAnIndexAttributeNamedInAnotherCaseLeavesWithItsAttribute(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'name', size: 64),
            Attribute::string(key: 'age', size: 64),
        ], [Index::key(key: 'mixed', attributes: ['Name', 'age'], lengths: [16, 32], orders: [OrderDirection::Desc, OrderDirection::Asc])]);

        $database->deleteAttribute(self::COLLECTION, 'name');

        $mixed = $this->index($database, 'mixed');
        $this->assertSame(['age'], $mixed->attributes, 'the attribute leaves the index whatever its case');
        $this->assertSame([32], $mixed->lengths);
        $this->assertSame([OrderDirection::Asc], $mixed->orders);
        $this->assertSchemaColumns($database, 'mixed', ['age']);

        $database->updateAttribute(self::COLLECTION, 'age', new Update(size: 128));
        $this->assertSame(128, $this->attribute($database, 'age')->size, 'the index left behind no longer blocks updates');
    }

    public function testADottedPathNamedInAnotherCaseLeavesWithItsObjectAttribute(): void
    {
        $database = $this->database(new Memory(), false, [
            Attribute::object(key: 'profile'),
            Attribute::string(key: 'name', size: 64),
        ], [Index::key(key: 'city_name', attributes: ['Profile.city', 'name'])]);

        $database->deleteAttribute(self::COLLECTION, 'profile');

        $this->assertSame(['name'], $this->index($database, 'city_name')->attributes);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAnIndexAttributeWithNoAttributeLeavesTheIndexOnTheNextShrink(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
            Attribute::string(key: 'ghost', size: 64),
        ], [
            Index::key(key: 'dangling', attributes: ['ghost', 'a', 'b']),
            Index::key(key: 'created', attributes: [Document::CREATED_AT, 'ghost', 'b']),
            Index::key(key: 'kept', attributes: ['a'], orders: [OrderDirection::Desc]),
        ]);
        $this->forgetAttribute($database, 'ghost');

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame(['a'], $this->attributeKeys($database));
        $this->assertSame([
            'dangling' => ['a'],
            'created' => [Document::CREATED_AT],
            'kept' => ['a'],
        ], $this->indexAttributes($database), 'an attribute that is not declared leaves every index, an internal one stays');
        $this->assertSchemaColumns($database, 'dangling', ['a']);

        $database->updateAttribute(self::COLLECTION, 'a', new Update(size: 128));
    }

    public function testAnIndexWithAnUndeclaredAttributeOnADeletedCollectionIsNotRebuilt(): void
    {
        $adapter = new RefusingMemory('pair');
        $database = $this->database($adapter, false, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'ghost', size: 64),
        ], [Index::unique(key: 'pair', attributes: ['a', 'ghost'])]);
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));
        $database->createRelationship(self::COLLECTION, Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $this->forgetAttribute($database, 'ghost');
        $adapter->armed = true;

        $database->deleteCollection(self::COLLECTION);

        $this->assertNull($database->findCollection(self::COLLECTION), 'the collection is deleted without rebuilding its indexes');
        $this->assertSame(['name'], \array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            $database->getCollection('authors')->attributes(),
        ), 'the relationship leaves the related collection');
    }

    public function testADottedPathIntoADeclaredObjectAttributeStaysThroughTheShrink(): void
    {
        $database = $this->database(new Memory(), false, [
            Attribute::object(key: 'profile'),
            Attribute::string(key: 'b', size: 64),
            Attribute::string(key: 'ghost', size: 64),
        ], [Index::key(key: 'city', attributes: ['profile.city', 'ghost', 'b'])]);
        $this->forgetAttribute($database, 'ghost');

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame(['profile.city'], $this->index($database, 'city')->attributes);
    }

    public function testAnIndexTheEngineNoLongerHoldsIsShrunk(): void
    {
        $adapter = new class () extends Memory {
            #[\Override]
            public function deleteIndex(string $collection, string $key): bool
            {
                if ($key === 'gone') {
                    throw new NotFoundException('Index not found');
                }

                return parent::deleteIndex($collection, $key);
            }
        };
        $database = $this->database($adapter, false, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [Index::key(key: 'gone', attributes: ['a', 'b'])]);

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame(['gone' => ['a']], $this->indexAttributes($database));
    }

    public function testAShrinkWritesTheIndexListOnce(): void
    {
        $adapter = new class () extends Memory {
            /** @var array<string, int> */
            public array $calls = [];

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
            {
                $this->calls['createIndex'] = ($this->calls['createIndex'] ?? 0) + 1;

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
            }

            #[\Override]
            public function deleteIndex(string $collection, string $key): bool
            {
                $this->calls['deleteIndex'] = ($this->calls['deleteIndex'] ?? 0) + 1;

                return parent::deleteIndex($collection, $key);
            }
        };
        $database = new class ($adapter, new Cache(new None())) extends Database {
            /** @var list<string> */
            public array $writes = [];

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($collection === self::METADATA && $id === ShrinkRobustnessTest::COLLECTION) {
                    $this->writes[] = \json_encode($document->getAttribute(Collection::INDEXES), \JSON_THROW_ON_ERROR);
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->prepare($database, false, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
            Attribute::string(key: 'c', size: 64),
            Attribute::string(key: 'd', size: 64),
        ], [
            Index::key(key: 'ab', attributes: ['a', 'b']),
            Index::key(key: 'ca', attributes: ['c', 'a']),
            Index::key(key: 'ad', attributes: ['a', 'd'], orders: [null, OrderDirection::Desc]),
            Index::key(key: 'bc', attributes: ['b', 'c']),
        ]);
        $before = \json_encode($database->getCollection(self::COLLECTION)->getAttribute(Collection::INDEXES), \JSON_THROW_ON_ERROR);
        $database->writes = [];
        $adapter->calls = [];

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame(['deleteIndex' => 3, 'createIndex' => 3], $adapter->calls, 'each index is shrunk once in the engine');
        $this->assertCount(2, $database->writes, 'one write for the index list and one for the attributes');
        $changes = 0;
        $previous = $before;
        foreach ($database->writes as $write) {
            if ($write !== $previous) {
                $changes++;
            }
            $previous = $write;
        }
        $this->assertSame(1, $changes, 'the shrunk index list is written once');
        $this->assertSame(['ab' => ['b'], 'ca' => ['c'], 'ad' => ['d'], 'bc' => ['b', 'c']], $this->indexAttributes($database));
    }

    /**
     * @return list<string>
     */
    public static function attributesOf(Document $definition): array
    {
        return \array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            Collection::fromDocument($definition)->attributes(),
        );
    }

    private function forgetAttribute(Database $database, string $key): void
    {
        $database->getAdapter()->deleteAttribute(self::COLLECTION, $key);
        $stored = $database->silent(fn (): Document => $database->getDocument(Database::METADATA, self::COLLECTION));
        /** @var list<Document> $attributes */
        $attributes = $stored->getAttribute(Collection::ATTRIBUTES);
        $stored->setAttribute(Collection::ATTRIBUTES, \array_values(\array_filter(
            $attributes,
            static fn (Document $attribute): bool => $attribute->getId() !== $key,
        )));
        $database->silent(fn (): Document => $database->updateDocument(Database::METADATA, self::COLLECTION, $stored));
    }

    /**
     * @param  list<string>  $expected
     */
    private function assertSchemaColumns(Database $database, string $key, array $expected): void
    {
        if (! $database->getAdapter()->supports(Capability::SchemaIntrospection)) {
            return;
        }

        foreach ($database->getSchemaIndexes(self::COLLECTION) as $index) {
            if ($index->name === $key) {
                $this->assertSame($expected, \array_values(\array_filter(
                    \array_map(\strtolower(...), $index->columns),
                    static fn (string $column): bool => $column !== Storage::TENANT,
                )), "The schema must index {$key} on the columns its definition names");

                return;
            }
        }

        $this->fail("The schema has no index {$key}");
    }

    /**
     * @return array<string, list<string>>
     */
    private function indexAttributes(Database $database): array
    {
        $attributes = [];
        foreach ($database->getCollection(self::COLLECTION)->indexes() as $index) {
            $attributes[$index->key] = $index->attributes;
        }

        return $attributes;
    }

    private function index(Database $database, string $key): Index
    {
        foreach ($database->getCollection(self::COLLECTION)->indexes() as $index) {
            if ($index->key === $key) {
                return $index;
            }
        }

        $this->fail("No index {$key}");
    }

    /**
     * @return list<string>
     */
    private function attributeKeys(Database $database): array
    {
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection(self::COLLECTION)->attributes());
    }

    private function attribute(Database $database, string $key): Attribute
    {
        foreach ($database->getCollection(self::COLLECTION)->attributes() as $attribute) {
            if ($attribute->key === $key) {
                return $attribute;
            }
        }

        $this->fail("No attribute {$key}");
    }

    /**
     * @return list<string>
     */
    private static function permissions(): array
    {
        return [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
    }

    /**
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     */
    private function database(Adapter $adapter, bool $shared, array $attributes, array $indexes): Database
    {
        return $this->prepare(new Database($adapter, new Cache(new None())), $shared, $attributes, $indexes);
    }

    /**
     * @param  list<Attribute>  $attributes
     * @param  list<Index>  $indexes
     */
    private function prepare(Database $database, bool $shared, array $attributes, array $indexes): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database
            ->setAuthorization($authorization)
            ->setDatabase('shrink_robustness')
            ->setNamespace('shrink_robustness_'.\uniqid());
        if ($shared) {
            $database->setSharedTables(true)->setTenant(1);
        }
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: $attributes,
            indexes: $indexes,
            permissions: self::permissions(),
            documentSecurity: false,
        ));

        return $database;
    }
}
