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
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\Schema\Column;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Storage;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\IndexType;

final class DeleteAttributeIndexTest extends TestCase
{
    public const string REFUSED = 'refused';

    private const string COLLECTION = 'people';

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

    /**
     * @return iterable<string, array{Closure(): Adapter, bool, list<?OrderDirection>, list<?OrderDirection>}>
     */
    public static function equivalentOrders(): iterable
    {
        $orders = [
            'shrunk without orders, other ascending' => [[], [OrderDirection::Asc]],
            'shrunk with null orders, other ascending' => [[null, null], [OrderDirection::Asc]],
            'shrunk ascending, other without orders' => [[OrderDirection::Asc, OrderDirection::Asc], []],
        ];

        foreach (self::adapters() as $adapterName => [$adapter, $shared]) {
            foreach ($orders as $ordersName => [$shrunk, $other]) {
                yield "{$adapterName}, {$ordersName}" => [$adapter, $shared, $shrunk, $other];
            }
        }
    }

    /**
     * @return array<string, array{Closure(Throwable): Adapter}>
     */
    public static function failingAdapters(): array
    {
        return [
            'memory' => [static fn (Throwable $failure): Adapter => new class ($failure) extends Memory {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct();
                }

                #[\Override]
                public function deleteAttribute(string $collection, string $key): bool
                {
                    throw $this->failure;
                }
            }],
            'sqlite' => [static fn (Throwable $failure): Adapter => new class ($failure) extends SQLite {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct(new PDO('sqlite::memory:'));
                }

                #[\Override]
                public function deleteAttribute(string $collection, string $key): bool
                {
                    throw $this->failure;
                }
            }],
        ];
    }

    /**
     * @return array<string, array{Closure(Throwable): Adapter, bool}>
     */
    public static function refusingAdapters(): array
    {
        $memory = static fn (Throwable $failure): Adapter => new class ($failure) extends Memory {
            public function __construct(private readonly Throwable $failure)
            {
                parent::__construct();
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
            {
                if ($index->key === DeleteAttributeIndexTest::REFUSED && $index->attributes === ['b']) {
                    throw $this->failure;
                }

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
            }
        };
        $sqlite = static fn (Throwable $failure): Adapter => new class ($failure) extends SQLite {
            public function __construct(private readonly Throwable $failure)
            {
                parent::__construct(new PDO('sqlite::memory:'));
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = [], Event $event = Event::IndexCreate): bool
            {
                if ($index->key === DeleteAttributeIndexTest::REFUSED && $index->attributes === ['b']) {
                    throw $this->failure;
                }

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation, $event);
            }
        };

        return [
            'memory' => [$memory, false],
            'sqlite' => [$sqlite, false],
            'sqlite shared tables' => [$sqlite, true],
        ];
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAnIndexIsShrunkInPlaceKeepingTheLengthsAndOrdersOfTheRemainingAttributes(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
            Attribute::string(key: 'c', size: 64),
        ], [
            Index::key(key: 'first', attributes: ['c'], orders: [OrderDirection::Desc]),
            Index::key(key: 'triple', attributes: ['a', 'b', 'c'], lengths: [16, 32, 8], orders: [OrderDirection::Asc, OrderDirection::Desc, OrderDirection::Asc]),
            Index::key(key: 'last', attributes: ['a'], orders: [OrderDirection::Desc]),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame(['first', 'triple', 'last'], $this->indexKeys($database), 'The shrunk index must keep its stored position');
        $triple = $this->index($database, 'triple');
        $this->assertSame(IndexType::Key, $triple->type);
        $this->assertSame(['a', 'c'], $triple->attributes);
        $this->assertSame([16, 8], $triple->lengths, 'The length of each remaining attribute must stay at its position');
        $this->assertSame([OrderDirection::Asc, OrderDirection::Asc], $triple->orders, 'The order of each remaining attribute must stay at its position');
        $this->assertSchemaColumns($database, 'triple', ['a', 'c']);
        $this->assertSchemaColumns($database, 'first', ['c']);
        $this->assertSchemaColumns($database, 'last', ['a']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAnIndexLeftWithNoAttributeIsDroppedAndItsKeyCanBeReused(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [
            Index::key(key: 'solo', attributes: ['b']),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame([], $this->indexKeys($database), 'An index whose only attribute is deleted must be dropped');
        $this->assertNotContains('solo', $this->schemaIndexNames($database), 'No index may be left in the schema on the tenant column alone');

        $database->createIndex(self::COLLECTION, Index::key(key: 'solo', attributes: ['a']));

        $this->assertSame(['a'], $this->index($database, 'solo')->attributes);
        $this->assertSchemaColumns($database, 'solo', ['a']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAShrunkIndexIdenticalToAnotherIsDropped(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [
            Index::key(key: 'pair', attributes: ['a', 'b'], orders: [OrderDirection::Asc, OrderDirection::Desc]),
            Index::key(key: 'single', attributes: ['b'], orders: [OrderDirection::Desc]),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame(['single'], $this->indexKeys($database), 'A shrunk index with the type, attributes and orders of another must be dropped');
        $this->assertSame([OrderDirection::Desc], $this->index($database, 'single')->orders);
        $this->assertNotContains('pair', $this->schemaIndexNames($database));
        $this->assertSchemaColumns($database, 'single', ['b']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  list<?OrderDirection>  $shrunk
     * @param  list<?OrderDirection>  $other
     */
    #[DataProvider('equivalentOrders')]
    public function testAMissingOrderIsTheSameAsAscendingWhenComparingAShrunkIndex(Closure $adapter, bool $shared, array $shrunk, array $other): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [
            Index::key(key: 'pair', attributes: ['a', 'b'], orders: $shrunk),
            Index::key(key: 'single', attributes: ['b'], orders: $other),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame(['single'], $this->indexKeys($database), 'A missing or null order must compare equal to an ascending one');
        $this->assertNotContains('pair', $this->schemaIndexNames($database));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAShrunkIndexOfAnotherTypeIsRebuilt(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [
            Index::key(key: 'pair', attributes: ['a', 'b']),
            Index::unique(key: 'single', attributes: ['b']),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame(['pair', 'single'], $this->indexKeys($database), 'A key index is no duplicate of a unique index on the same attributes');
        $this->assertSame(IndexType::Key, $this->index($database, 'pair')->type);
        $this->assertSame(['b'], $this->index($database, 'pair')->attributes);
        $this->assertSame(IndexType::Unique, $this->index($database, 'single')->type);
        $this->assertSchemaColumns($database, 'pair', ['b']);
        $this->assertSchemaColumns($database, 'single', ['b']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testOfTwoIndexesShrunkToTheSameTheFirstIsKept(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [
            Index::key(key: 'first', attributes: ['a', 'b'], orders: [OrderDirection::Desc, OrderDirection::Asc]),
            Index::key(key: 'second', attributes: ['a', 'b'], orders: [OrderDirection::Asc, OrderDirection::Asc]),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame(['first'], $this->indexKeys($database), 'The second index must be compared with the first as already shrunk');
        $this->assertSame(['b'], $this->index($database, 'first')->attributes);
        $this->assertSame([OrderDirection::Asc], $this->index($database, 'first')->orders);
        $this->assertNotContains('second', $this->schemaIndexNames($database));
        $this->assertSchemaColumns($database, 'first', ['b']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUniqueIndexThatLosesAnAttributeIsDroppedOverDuplicateData(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [
            Index::key(key: 'first', attributes: ['b'], orders: [OrderDirection::Desc]),
            Index::unique(key: 'pair', attributes: ['a', 'b']),
            Index::key(key: 'last', attributes: ['a', 'b']),
        ]);
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'ada', 'a' => 'one', 'b' => 'same']));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'grace', 'a' => 'two', 'b' => 'same']));

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame(['b'], $this->attributeKeys($database), 'The attribute must be deleted although the remaining values repeat');
        $this->assertSame(['first', 'last'], $this->indexKeys($database), 'A unique index that loses an attribute must be dropped, never shrunk');
        $this->assertSame(['b'], $this->index($database, 'last')->attributes, 'A key index that loses an attribute must still be shrunk');
        $this->assertNotContains('pair', $this->schemaIndexNames($database), 'The dropped unique index must leave the schema');
        $this->assertSchemaColumns($database, 'first', ['b']);
        $this->assertSchemaColumns($database, 'last', ['b']);
        $this->assertSame('same', $database->getDocument(self::COLLECTION, 'ada')->getAttribute('b'), 'The remaining values must be kept');
        $this->assertSame('same', $database->getDocument(self::COLLECTION, 'grace')->getAttribute('b'));

        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'linus', 'b' => 'same']));
        $this->assertSame(3, $database->count(self::COLLECTION), 'No unique index may be left on the remaining attribute');
    }

    /**
     * @param  Closure(Throwable): Adapter  $adapter
     */
    #[DataProvider('refusingAdapters')]
    public function testAFailedRebuildRestoresEveryIndexInOrderAndKeepsTheAttribute(Closure $adapter, bool $shared): void
    {
        $failure = new RuntimeException('the shrunk index could not be created');
        $database = $this->database($adapter($failure), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
        ], [
            Index::key(key: 'first', attributes: ['b'], orders: [OrderDirection::Desc]),
            Index::unique(key: 'pair', attributes: ['a', 'b']),
            Index::key(key: self::REFUSED, attributes: ['a', 'b']),
        ]);
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'ada', 'a' => 'one', 'b' => 'same']));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'grace', 'a' => 'two', 'b' => 'same']));
        $definitions = $this->definitions($database);

        try {
            $database->deleteAttribute(self::COLLECTION, 'a');
            $this->fail('a shrunk index the engine refuses must fail the delete');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error, 'The adapter failure must reach the caller unchanged');
        }

        $this->assertSame(['a', 'b'], $this->attributeKeys($database), 'The attribute must be kept');
        $this->assertSame($definitions, $this->definitions($database), 'Every index must be restored in its original order');
        $this->assertSame('one', $database->getDocument(self::COLLECTION, 'ada')->getAttribute('a'), 'The values of the attribute must be kept');
        $this->assertSame('two', $database->getDocument(self::COLLECTION, 'grace')->getAttribute('a'));
        if ($database->getAdapter()->supports(Capability::SchemaIntrospection)) {
            $this->assertContains('a', $this->schemaColumnNames($database), 'The column must not be dropped');
        }
        $this->assertSchemaColumns($database, 'first', ['b']);
        $this->assertSchemaColumns($database, 'pair', ['a', 'b']);
        $this->assertSchemaColumns($database, self::REFUSED, ['a', 'b']);

        $refusal = null;
        try {
            $database->createDocument(self::COLLECTION, new Document([Document::ID => 'linus', 'a' => 'one', 'b' => 'same']));
        } catch (Throwable $caught) {
            $refusal = $caught;
        }
        $this->assertInstanceOf(DuplicateException::class, $refusal, 'The restored unique index must still refuse a duplicate');
    }

    public function testDeletingAnObjectAttributeRemovesThePathsUnderItFromItsIndexes(): void
    {
        $adapter = new Memory();
        $this->assertTrue($adapter->supports(Capability::Objects));
        $database = $this->database($adapter, false, [
            Attribute::string(key: 'name', size: 64),
            Attribute::object(key: 'profile'),
            Attribute::string(key: 'profile.name', size: 64),
        ], [
            Index::key(key: 'by_city', attributes: ['profile.city', 'name'], orders: [OrderDirection::Desc, OrderDirection::Asc]),
            Index::key(key: 'by_profile_name', attributes: ['profile.name']),
            Index::key(key: 'by_country', attributes: ['profile.country']),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'profile');

        $this->assertSame([
            'by_city' => ['name'],
            'by_profile_name' => ['profile.name'],
        ], $this->indexAttributes($database), 'A path under the object goes with it; an attribute whose own key has the dotted prefix stays');
        $this->assertSame([OrderDirection::Asc], $this->index($database, 'by_city')->orders);
    }

    /**
     * @param  Closure(Throwable): Adapter  $adapter
     */
    #[DataProvider('failingAdapters')]
    public function testAFailedColumnDropRestoresTheIndexesInOrder(Closure $adapter): void
    {
        $failure = new RuntimeException('the column could not be dropped');
        $database = $this->database($adapter($failure), false, ...$this->restorable());
        $definitions = $this->definitions($database);

        try {
            $database->deleteAttribute(self::COLLECTION, 'a');
            $this->fail('a failed column drop must fail the delete');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error, 'The adapter failure must reach the caller unchanged');
        }

        $this->assertRestored($database, $definitions);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAFailedMetadataWriteRestoresTheIndexesInOrder(Closure $adapter, bool $shared): void
    {
        $failure = new RuntimeException('the definition could not be written');
        $database = new class ($adapter(), new Cache(new None()), $failure) extends Database {
            public bool $armed = false;

            public function __construct(Adapter $adapter, Cache $cache, private readonly RuntimeException $failure)
            {
                parent::__construct($adapter, $cache);
            }

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($this->armed && $collection === self::METADATA && ! \in_array('a', DeleteAttributeIndexTest::attributesOf($document), true)) {
                    throw $this->failure;
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->prepare($database, $shared, ...$this->restorable());
        $definitions = $this->definitions($database);
        $database->armed = true;

        try {
            $database->deleteAttribute(self::COLLECTION, 'a');
            $this->fail('a failed metadata write must fail the delete');
        } catch (DatabaseException $error) {
            $this->assertSame($failure, $error->getPrevious());
        }

        $database->armed = false;
        $this->assertRestored($database, $definitions);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUniqueIndexThatLosesAnAttributeIsDroppedBesideAKeyIndexOnTheRest(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared, [
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'x', size: 64),
        ], [
            Index::unique(key: 'pair', attributes: ['a', 'x']),
            Index::key(key: 'single', attributes: ['a']),
        ]);
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'ada', 'a' => 'one', 'x' => 'first']));

        $database->deleteAttribute(self::COLLECTION, 'x');

        $this->assertSame(['single'], $this->indexKeys($database), 'A unique index that loses an attribute must be dropped, not shrunk into a stricter one');
        $this->assertSame(IndexType::Key, $this->index($database, 'single')->type);
        $this->assertSame(['a'], $this->index($database, 'single')->attributes);
        $this->assertNotContains('pair', $this->schemaIndexNames($database), 'The dropped unique index must leave the schema');
        $this->assertSchemaColumns($database, 'single', ['a']);

        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'grace', 'a' => 'one']));
        $this->assertSame(2, $database->count(self::COLLECTION), 'A duplicate of the remaining attribute must be accepted');
    }

    public function testUpdatingAnAttributeRevalidatesOnlyTheIndexesThatNameIt(): void
    {
        $database = $this->database(new Memory(), false, [
            Attribute::string(key: 'name', size: 64),
            Attribute::string(key: 'other', size: 64),
        ], []);
        $permissions = [Permission::create(Role::any()), Permission::read(Role::any())];
        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64)], permissions: $permissions));
        $database->createRelationship(self::COLLECTION, Relationship::oneToMany(relatedCollection: 'books', key: 'books', twoWay: true, twoWayKey: 'author'));
        $database->skipValidation(fn (): Index => $database->createIndex(self::COLLECTION, Index::key(key: 'legacy', attributes: ['books', 'name'])));

        $updated = $database->updateAttribute(self::COLLECTION, 'other', new Update(size: 128));
        $this->assertSame(128, $updated->size, 'An index that does not name the attribute must not block its update');

        try {
            $database->updateAttribute(self::COLLECTION, 'name', new Update(size: 128));
            $this->fail('an index naming a relationship without a column must refuse an update to its other attributes');
        } catch (IndexException $error) {
            $this->assertSame('Cannot index relationship "books": its value is stored on the related collection.', $error->getMessage());
        }

        $this->assertSame(64, $this->attribute($database, 'name')->size, 'The refused update must leave the attribute as it was');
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

    /**
     * @return array{list<Attribute>, list<Index>}
     */
    private function restorable(): array
    {
        return [[
            Attribute::string(key: 'a', size: 64),
            Attribute::string(key: 'b', size: 64),
            Attribute::string(key: 'c', size: 64),
        ], [
            Index::key(key: 'first', attributes: ['c']),
            Index::key(key: 'pair', attributes: ['a', 'b'], lengths: [16, 32], orders: [OrderDirection::Desc, OrderDirection::Asc]),
            Index::key(key: 'solo', attributes: ['a'], orders: [OrderDirection::Desc]),
            Index::key(key: 'last', attributes: ['b'], orders: [OrderDirection::Desc]),
        ]];
    }

    /**
     * @param  list<array<string, mixed>>  $definitions
     */
    private function assertRestored(Database $database, array $definitions): void
    {
        $this->assertSame(['a', 'b', 'c'], $this->attributeKeys($database), 'The attribute must be kept');
        $this->assertSame($definitions, $this->definitions($database), 'Every index must be restored in its original order');
        $this->assertSchemaColumns($database, 'first', ['c']);
        $this->assertSchemaColumns($database, 'pair', ['a', 'b']);
        $this->assertSchemaColumns($database, 'solo', ['a']);
        $this->assertSchemaColumns($database, 'last', ['b']);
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
                    $index->columns,
                    static fn (string $column): bool => $column !== Storage::TENANT,
                )), "The schema must index {$key} on the columns its definition names");

                return;
            }
        }

        $this->fail("The schema has no index {$key}");
    }

    /**
     * @return list<string>
     */
    private function schemaIndexNames(Database $database): array
    {
        return \array_map(static fn (SchemaIndex $index): string => $index->name, $database->getSchemaIndexes(self::COLLECTION));
    }

    /**
     * @return list<string>
     */
    private function schemaColumnNames(Database $database): array
    {
        return \array_map(static fn (Column $column): string => $column->name, $database->getSchemaAttributes(self::COLLECTION));
    }

    /**
     * @return list<array<string, mixed>>
     */
    private function definitions(Database $database): array
    {
        return \array_map(
            static fn (Index $index): array => $index->toDocument()->getArrayCopy(),
            $database->getCollection(self::COLLECTION)->indexes(),
        );
    }

    /**
     * @return list<string>
     */
    private function indexKeys(Database $database): array
    {
        return \array_map(static fn (Index $index): string => $index->key, $database->getCollection(self::COLLECTION)->indexes());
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

        $this->fail("The collection has no index {$key}");
    }

    /**
     * @return list<string>
     */
    private function attributeKeys(Database $database): array
    {
        return self::attributesOf($database->getCollection(self::COLLECTION));
    }

    private function attribute(Database $database, string $key): Attribute
    {
        foreach ($database->getCollection(self::COLLECTION)->attributes() as $attribute) {
            if ($attribute->key === $key) {
                return $attribute;
            }
        }

        $this->fail("The collection has no attribute {$key}");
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
            ->setDatabase('delete_attribute_index')
            ->setNamespace('delete_attribute_index_'.\uniqid());
        if ($shared) {
            $database->setSharedTables(true)->setTenant(1);
        }
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: $attributes,
            indexes: $indexes,
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any())],
            documentSecurity: false,
        ));

        return $database;
    }
}
