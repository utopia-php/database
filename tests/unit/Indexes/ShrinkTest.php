<?php

namespace Tests\Unit\Indexes;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Tests\Unit\Event\RecordingLifecycle;
use Tests\Unit\Support\VerdictMemory;
use Throwable;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update as AttributeUpdate;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update as RelationshipUpdate;
use Utopia\Database\Role;
use Utopia\Database\Storage;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;

final class ShrinkTest extends TestCase
{
    private const string COLLECTION = 'people';

    /**
     * @return array<string, array{Adapter, bool}>
     */
    public static function adapters(): array
    {
        return [
            'memory' => [new Memory(), false],
            'sqlite' => [new SQLite(new PDO('sqlite::memory:')), false],
            'sqlite shared tables' => [new SQLite(new PDO('sqlite::memory:')), true],
        ];
    }

    /**
     * @return iterable<string, array{Adapter, bool, list<Index>, array<string, list<string>>}>
     */
    public static function duplicates(): iterable
    {
        $rows = [
            'shrunk onto another' => [[Index::key(key: 'pair', attributes: ['a', 'b'], orders: [OrderDirection::Asc, OrderDirection::Desc]), Index::key(key: 'single', attributes: ['b'], orders: [OrderDirection::Desc])], ['single' => ['b']]],
            'missing orders against ascending' => [[Index::key(key: 'pair', attributes: ['a', 'b']), Index::key(key: 'single', attributes: ['b'], orders: [OrderDirection::Asc])], ['single' => ['b']]],
            'null orders against ascending' => [[Index::key(key: 'pair', attributes: ['a', 'b'], orders: [null, null]), Index::key(key: 'single', attributes: ['b'], orders: [OrderDirection::Asc])], ['single' => ['b']]],
            'ascending against missing orders' => [[Index::key(key: 'pair', attributes: ['a', 'b'], orders: [OrderDirection::Asc, OrderDirection::Asc]), Index::key(key: 'single', attributes: ['b'])], ['single' => ['b']]],
            'two shrunk onto each other' => [[Index::key(key: 'first', attributes: ['a', 'b'], orders: [OrderDirection::Desc, OrderDirection::Asc]), Index::key(key: 'second', attributes: ['a', 'b'])], ['first' => ['b']]],
            'another type is kept' => [[Index::key(key: 'pair', attributes: ['a', 'b']), Index::unique(key: 'single', attributes: ['b'])], ['pair' => ['b'], 'single' => ['b']]],
        ];

        foreach ($rows as $rowName => [$indexes, $expected]) {
            foreach (self::adapters() as $adapterName => [$adapter, $shared]) {
                yield "{$adapterName}, {$rowName}" => [$adapter, $shared, $indexes, $expected];
            }
        }
    }

    /**
     * @return array<string, array{string, ?string}>
     */
    public static function failures(): array
    {
        return [
            'rebuild' => ['createIndex', 'one'],
            'column drop' => ['deleteAttribute', 'one'],
            'metadata write' => ['updateDocument', null],
        ];
    }

    /**
     * @return iterable<string, array{Adapter, bool, string, Event, Closure(Database): mixed, Closure(Database): mixed}>
     */
    public static function operations(): iterable
    {
        $twoWay = static fn (Database $database): mixed => $database->createRelationship(self::COLLECTION, Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'people'));
        $rows = [
            'attribute delete' => ['year', Event::AttributeDelete, static fn (Database $database): mixed => null, static function (Database $database): void {
                $database->deleteAttribute(self::COLLECTION, 'year');
            }],
            'relationship delete' => ['author', Event::AttributeDelete, $twoWay, static function (Database $database): void {
                $database->deleteRelationship(self::COLLECTION, 'author');
            }],
            'collection delete' => ['author', Event::CollectionDelete, $twoWay, static function (Database $database): void {
                $database->deleteCollection('authors');
            }],
            'one-way flip' => ['author', Event::AttributeUpdate, static fn (Database $database): mixed => $database->createRelationship('authors', Relationship::oneToOne(relatedCollection: self::COLLECTION, twoWay: true, key: 'person', twoWayKey: 'author')), static fn (Database $database): mixed => $database->updateRelationship('authors', 'person', new RelationshipUpdate(twoWay: false))],
        ];

        foreach ($rows as $rowName => [$removed, $heard, $setup, $operation]) {
            foreach (self::adapters() as $adapterName => [$adapter, $shared]) {
                yield "{$adapterName}, {$rowName}" => [$adapter, $shared, $removed, $heard, $setup, $operation];
            }
        }
    }

    /**
     * @return iterable<string, array{string, Closure(Database): mixed, Closure(Database): mixed}>
     */
    public static function sharedOperations(): iterable
    {
        foreach (self::operations() as $name => [$adapter, $shared, $removed, $heard, $setup, $operation]) {
            if (\str_starts_with($name, 'memory, ')) {
                yield \substr($name, \strlen('memory, ')) => [$removed, $setup, $operation];
            }
        }
    }

    /**
     * @return iterable<string, array{string, Closure(Database): mixed, Closure(Database): mixed, list<string>}>
     */
    public static function sharedChanges(): iterable
    {
        foreach (self::sharedOperations() as $name => [$removed, $setup, $operation]) {
            yield $name => [$removed, $setup, $operation, $name === 'one-way flip'
                ? ['delete people.own', 'create people.own']
                : ['delete people.listed', 'delete people.own', 'create people.own']];
        }
    }

    /**
     * @return iterable<string, array{string, Closure(Database): mixed, Closure(Database): mixed, int}>
     */
    public static function definitionWrites(): iterable
    {
        $writes = ['attribute delete' => 1, 'relationship delete' => 2, 'collection delete' => 2];
        foreach (self::sharedOperations() as $name => [$removed, $setup, $operation]) {
            if (isset($writes[$name])) {
                yield $name => [$removed, $setup, $operation, $writes[$name]];
            }
        }
    }

    #[DataProvider('adapters')]
    public function testAnIndexIsShrunkInPlaceKeepingTheLengthsAndOrdersOfTheRestOrDroppedWhenEmptied(Adapter $adapter, bool $shared): void
    {
        $database = $this->database($adapter, $shared, ['a', 'b', 'c'], [
            Index::key(key: 'first', attributes: ['c'], orders: [OrderDirection::Desc]),
            Index::key(key: 'triple', attributes: ['a', 'b', 'c'], lengths: [16, 32, 8], orders: [OrderDirection::Asc, OrderDirection::Desc, OrderDirection::Asc]),
            Index::key(key: 'solo', attributes: ['b']),
            Index::key(key: 'mixed', attributes: ['B', 'c'], lengths: [16, 32], orders: [OrderDirection::Desc, OrderDirection::Asc]),
            Index::key(key: 'last', attributes: ['a'], orders: [OrderDirection::Desc]),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'b');

        $expected = ['first' => ['c'], 'triple' => ['a', 'c'], 'mixed' => ['c'], 'last' => ['a']];
        $this->assertSame($expected, $this->indexes($database), 'the shrunk index keeps its position, the emptied one is dropped, the case is ignored');
        $this->assertSame([[16, 8], [OrderDirection::Asc, OrderDirection::Asc]], [$this->index($database, 'triple')->lengths, $this->index($database, 'triple')->orders]);
        $this->assertSame([[32], [OrderDirection::Asc]], [$this->index($database, 'mixed')->lengths, $this->index($database, 'mixed')->orders]);
        $this->assertSchema($database, $expected);
        $this->assertSame(128, $database->updateAttribute(self::COLLECTION, 'c', new AttributeUpdate(size: 128))->size, 'no index left behind blocks an update');

        $database->createIndex(self::COLLECTION, Index::key(key: 'solo', attributes: ['c', 'a']));

        $this->assertSame([...$expected, 'solo' => ['c', 'a']], $this->indexes($database), 'the key of the emptied index can be reused');
        $this->assertSchema($database, [...$expected, 'solo' => ['c', 'a']]);
    }

    /**
     * @param  list<Index>  $indexes
     * @param  array<string, list<string>>  $expected
     */
    #[DataProvider('duplicates')]
    public function testAShrunkIndexIdenticalToAnotherOfItsTypeIsDropped(Adapter $adapter, bool $shared, array $indexes, array $expected): void
    {
        $database = $this->database($adapter, $shared, ['a', 'b'], $indexes);

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame($expected, $this->indexes($database), 'a missing order is the same as ascending, another type is no duplicate');
        $this->assertSchema($database, $expected);
    }

    #[DataProvider('adapters')]
    public function testAShrunkFullColumnIndexIsKeptBesideAPrefixIndexWhereIdenticalIndexesAreAllowed(Adapter $adapter, bool $shared): void
    {
        $database = $this->database($adapter, $shared, ['a', 'b'], [
            Index::key(key: 'pair', attributes: ['a', 'b']),
            Index::key(key: 'prefix', attributes: ['b'], lengths: [8]),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'a');

        $expected = $adapter->supports(Capability::IndexIdentical) ? ['pair' => ['b'], 'prefix' => ['b']] : ['prefix' => ['b']];
        $this->assertSame($expected, $this->indexes($database), 'a full column index differs from a prefix index only where the engine tells them apart');
        $this->assertSame([8], $this->index($database, 'prefix')->lengths);
        $this->assertSchema($database, $expected);
    }

    #[DataProvider('adapters')]
    public function testAUniqueIndexLosingAnAttributeIsDroppedOverDuplicateDataWhileAKeyIndexShrinks(Adapter $adapter, bool $shared): void
    {
        $database = $this->database($adapter, $shared, ['a', 'b'], [
            Index::key(key: 'first', attributes: ['b'], orders: [OrderDirection::Desc]),
            Index::unique(key: 'pair', attributes: ['a', 'b']),
            Index::key(key: 'last', attributes: ['a', 'b']),
        ]);
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'ada', 'a' => 'one', 'b' => 'same']));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'grace', 'a' => 'two', 'b' => 'same']));

        $database->deleteAttribute(self::COLLECTION, 'a');

        $this->assertSame(['b'], \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection(self::COLLECTION)->attributes()));
        $this->assertSame(['first' => ['b'], 'last' => ['b']], $this->indexes($database), 'a unique index is dropped, never shrunk');
        $this->assertSchema($database, ['first' => ['b'], 'last' => ['b']]);
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'linus', 'b' => 'same']));
        $this->assertSame(3, $database->count(self::COLLECTION), 'no unique index is left on the rest');
    }

    public function testDeletingAnObjectAttributeRemovesThePathsUnderItWhateverTheirCase(): void
    {
        $database = $this->database(new Memory(), false, [Attribute::object(key: 'profile'), 'name', 'profile.name', 'b'], [
            Index::key(key: 'by_city', attributes: ['profile.city', 'b', 'name'], orders: [OrderDirection::Desc, null, OrderDirection::Asc]),
            Index::key(key: 'by_country', attributes: ['Profile.country']),
            Index::key(key: 'by_profile_name', attributes: ['profile.name']),
        ]);

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame(['by_city' => ['profile.city', 'name'], 'by_country' => ['Profile.country'], 'by_profile_name' => ['profile.name']], $this->indexes($database), 'a path into a declared object stays');

        $database->deleteAttribute(self::COLLECTION, 'profile');

        $this->assertSame(['by_city' => ['name'], 'by_profile_name' => ['profile.name']], $this->indexes($database), 'an attribute whose own key has the dotted prefix stays');
        $this->assertSame([OrderDirection::Asc], $this->index($database, 'by_city')->orders);
    }

    #[DataProvider('adapters')]
    public function testAnIndexOnAnUndeclaredAttributeOutlivesTheDeleteOfAnother(Adapter $adapter, bool $shared): void
    {
        $database = $this->database($adapter, $shared, ['a', 'b', 'ghost'], [
            Index::unique(key: 'pair', attributes: ['a', 'ghost']),
            Index::key(key: 'created', attributes: [Document::CREATED_AT, 'b']),
        ]);
        $this->forget($database, 'ghost');

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame(['pair' => ['a', 'ghost'], 'created' => [Document::CREATED_AT]], $this->indexes($database), 'only the deleted attribute leaves an index');
    }

    /**
     * @param  Closure(Database): mixed  $setup
     * @param  Closure(Database): mixed  $operation
     */
    #[DataProvider('operations')]
    public function testAShrinkDispatchesNoIndexEvent(Adapter $adapter, bool $shared, string $removed, Event $heard, Closure $setup, Closure $operation): void
    {
        $database = $this->database($adapter, $shared, ['title', 'name', Attribute::integer(key: 'year')], []);
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)]));
        $setup($database);
        $database->createIndex(self::COLLECTION, Index::key(key: 'shrunk', attributes: ['title', $removed], lengths: [32, null]));
        $database->createIndex(self::COLLECTION, Index::unique(key: 'dropped', attributes: [$removed, 'name'], lengths: [null, 32]));
        $recorder = new RecordingLifecycle();
        $database->addHook($recorder);

        $operation($database);

        $this->assertSame(['title'], $this->index($database, 'shrunk')->attributes);
        $this->assertArrayNotHasKey('dropped', $this->indexes($database));
        $this->assertNotSame([], $recorder->received($heard), 'the listener hears the operation itself');
        $this->assertSame([], \array_values(\array_filter($recorder->getEvents(), static fn (Event $event): bool => \str_starts_with($event->name, 'Index'))));
    }

    /**
     * @param  Closure(Database): mixed  $setup
     * @param  Closure(Database): mixed  $operation
     */
    #[DataProvider('definitionWrites')]
    public function testAShrinkWritesEachDefinitionOnlyWithTheOperation(string $removed, Closure $setup, Closure $operation, int $expected): void
    {
        $database = new class (new Memory(), new Cache(new None())) extends Database {
            public int $writes = 0;

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($collection === self::METADATA) {
                    $this->writes++;
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->database($database, false, ['title', 'name', Attribute::integer(key: 'year')], []);
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)]));
        $setup($database);
        $database->createIndex(self::COLLECTION, Index::key(key: 'shrunk', attributes: ['title', $removed], lengths: [32, null]));
        $database->createIndex(self::COLLECTION, Index::unique(key: 'dropped', attributes: [$removed, 'name'], lengths: [null, 32]));
        $database->writes = 0;

        $operation($database);

        $this->assertSame(['title'], $this->index($database, 'shrunk')->attributes);
        $this->assertSame($expected, $database->writes, 'the shrunk index lists go into the definitions the operation writes');
    }

    /**
     * @param  Closure(Database): mixed  $setup
     * @param  Closure(Database): mixed  $operation
     * @param  list<string>  $expected
     */
    #[DataProvider('sharedChanges')]
    public function testOnlyAOneWayFlipLeavesTheIndexAnotherTenantListsInTheSharedTable(string $removed, Closure $setup, Closure $operation, array $expected): void
    {
        $changes = [];
        $attributes = [Attribute::string(key: 'title', size: 64), Attribute::string(key: 'name', size: 64), Attribute::integer(key: 'year')];
        $database = $this->database($this->recording($changes), true, $attributes, []);
        foreach ([2, 1] as $tenant) {
            $database->setTenant($tenant);
            if ($tenant === 2) {
                $database->createCollection(Collection::create(id: self::COLLECTION, attributes: $attributes, documentSecurity: false));
            }
            $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)]));
            $setup($database);
            $database->createIndex(self::COLLECTION, Index::unique(key: 'listed', attributes: [$removed, 'name'], lengths: [null, 32]));
            if ($tenant === 1) {
                $database->createIndex(self::COLLECTION, Index::key(key: 'own', attributes: ['title', $removed], lengths: [32, null]));
            }
        }
        $changes = [];

        $operation($database);

        $this->assertSame(['own' => ['title']], $this->indexes($database), 'the definition of the tenant shrinks as it does without shared tables');
        $this->assertSame($expected, self::userIndexChanges($changes), 'a flip keeps the column, so the index tenant 2 lists stays in the engine; a column drop removes the column for every tenant, so its indexes go as on deleteIndex');
        $database->setTenant(2);
        $this->assertSame([$removed, 'name'], $this->index($database, 'listed')->attributes);
    }

    public function testAOneWayFlipOnADefinitionWithoutATenantDropsTheEngineIndex(): void
    {
        $changes = [];
        $database = new Database($this->recording($changes), new Cache(new None()));
        $database->setSharedTables(true)->setTenant(null);
        $database = $this->database($database, false, ['name'], []);
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)]));
        $database->createRelationship('authors', Relationship::oneToOne(relatedCollection: self::COLLECTION, twoWay: true, key: 'person', twoWayKey: 'author'));
        $database->createIndex(self::COLLECTION, Index::unique(key: 'listed', attributes: ['author', 'name'], lengths: [null, 32]));
        $database->setTenant(1);
        $changes = [];

        $database->updateRelationship('authors', 'person', new RelationshipUpdate(twoWay: false));

        $this->assertSame([], $this->indexes($database));
        $this->assertSame(['delete people.listed'], self::userIndexChanges($changes), 'the definition read under tenant 1 is its own, not another tenant\'s');
    }

    #[DataProvider('failures')]
    public function testAFailedDeleteRestoresEveryIndexInOrderAndKeepsTheAttribute(string $failing, ?string $value): void
    {
        $failure = new RuntimeException("{$failing} failed");
        $adapter = new VerdictMemory();
        $database = new class ($adapter, new Cache(new None())) extends Database {
            public ?Throwable $failure = null;

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($this->failure !== null && $collection === self::METADATA && ! \in_array('a', \array_map(static fn (Attribute $attribute): string => $attribute->key, Collection::fromDocument($document)->attributes()), true)) {
                    throw $this->failure;
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->database($database, false, ['a', 'b', 'c'], [
            Index::key(key: 'first', attributes: ['c']),
            Index::unique(key: 'pair', attributes: ['a', 'b'], lengths: [16, 32], orders: [OrderDirection::Desc, OrderDirection::Asc]),
            Index::key(key: 'solo', attributes: ['a'], orders: [OrderDirection::Desc]),
            Index::key(key: 'refused', attributes: ['a', 'b']),
            Index::key(key: 'last', attributes: ['b'], orders: [OrderDirection::Desc]),
        ]);
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'ada', 'a' => 'one', 'b' => 'same', 'c' => 'kept']));
        $definitions = $this->definitions($database);
        $database->failure = $failing === 'updateDocument' ? $failure : null;
        if ($database->failure === null) {
            $adapter->verdicts[$failing] = self::throwOnce($failure);
        }

        try {
            $database->deleteAttribute(self::COLLECTION, 'a');
            $this->fail('the delete must fail');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error instanceof DatabaseException ? $error->getPrevious() : $error, 'the failure reaches the caller: '.$error->getMessage());
        }

        $database->failure = null;
        $this->assertSame(['a', 'b', 'c'], \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection(self::COLLECTION)->attributes()));
        $this->assertSame($definitions, $this->definitions($database), 'every index is restored in its place');
        $this->assertSame($value, $database->getDocument(self::COLLECTION, 'ada')->getAttribute('a'), 'a column dropped before the failure is recreated empty');
    }

    public function testAFailedRestoreIsReportedAsAnIncompleteRollback(): void
    {
        $adapter = new VerdictMemory();
        $database = $this->database($adapter, false, ['a', 'x'], [Index::key(key: 'pair', attributes: ['a', 'x'])]);
        $adapter->verdicts['createIndex'] = static fn (): ?bool => throw new RuntimeException('the engine refused the index');

        $this->expectException(DatabaseException::class);
        $this->expectExceptionMessage('rollback incomplete');

        $database->deleteAttribute(self::COLLECTION, 'x');
    }

    public function testAFailedRestoreAfterAFailedColumnRecreateReportsBoth(): void
    {
        $adapter = new VerdictMemory();
        $database = new class ($adapter, new Cache(new None())) extends Database {
            public bool $failing = false;

            #[\Override]
            public function updateDocument(string $collection, string $id, Document $document): Document
            {
                if ($this->failing && $collection === self::METADATA && ! \in_array('x', \array_map(static fn (Attribute $attribute): string => $attribute->key, Collection::fromDocument($document)->attributes()), true)) {
                    throw new RuntimeException('the definition could not be written');
                }

                return parent::updateDocument($collection, $id, $document);
            }
        };
        $this->database($database, false, ['a', 'x'], [Index::key(key: 'pair', attributes: ['a', 'x'])]);
        $database->failing = true;
        $created = 0;
        $adapter->verdicts['createIndex'] = static function () use (&$created): ?bool {
            return $created++ === 0 ? null : throw new RuntimeException('the index could not be restored');
        };
        $adapter->verdicts['createAttribute'] = static fn (): ?bool => throw new RuntimeException('the column could not be recreated');

        try {
            $database->deleteAttribute(self::COLLECTION, 'x');
            $this->fail('the delete must fail');
        } catch (DatabaseException $error) {
            $this->assertStringContainsString('the index could not be restored', $error->getMessage());
            $this->assertStringContainsString('the column could not be recreated', $error->getMessage());
        }
    }

    public function testAnIndexTheEngineNoLongerHoldsIsShrunk(): void
    {
        $adapter = new VerdictMemory();
        $database = $this->database($adapter, false, ['a', 'b'], [Index::key(key: 'gone', attributes: ['a', 'b'])]);
        $adapter->verdicts['deleteIndex'] = self::throwOnce(new NotFoundException('Index not found'));

        $database->deleteAttribute(self::COLLECTION, 'b');

        $this->assertSame(['gone' => ['a']], $this->indexes($database));
    }

    /**
     * @param  list<string>  $changes
     */
    private function recording(array &$changes): Memory
    {
        $record = static function (string $change) use (&$changes): void {
            $changes[] = $change;
        };

        return new class ($record) extends Memory {
            /**
             * @param  Closure(string): void  $record
             */
            public function __construct(private readonly Closure $record)
            {
                parent::__construct();
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
            {
                ($this->record)("create {$collection}.{$index->key}");

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
            }

            #[\Override]
            public function deleteIndex(string $collection, string $key): bool
            {
                ($this->record)("delete {$collection}.{$key}");

                return parent::deleteIndex($collection, $key);
            }
        };
    }

    /**
     * @param  list<string>  $changes
     * @return list<string>
     */
    private static function userIndexChanges(array $changes): array
    {
        return \array_values(\array_filter($changes, static fn (string $change): bool => \preg_match('/^(create|delete) '.self::COLLECTION.'\.[^_]/', $change) === 1));
    }

    /**
     * @return Closure(): ?bool
     */
    private static function throwOnce(Throwable $failure): Closure
    {
        $calls = 0;

        return static function () use (&$calls, $failure): ?bool {
            return $calls++ === 0 ? throw $failure : null;
        };
    }

    /**
     * @param  array<string, list<string>>  $expected
     */
    private function assertSchema(Database $database, array $expected): void
    {
        if (! $database->getAdapter()->supports(Capability::SchemaIntrospection)) {
            return;
        }

        $indexes = [];
        foreach ($database->getSchemaIndexes(self::COLLECTION) as $index) {
            if (! \str_starts_with($index->name, '_')) {
                $indexes[$index->name] = \array_values(\array_filter($index->columns, static fn (string $column): bool => $column !== Storage::TENANT));
            }
        }
        \ksort($indexes);
        \ksort($expected);

        $this->assertSame($expected, $indexes, 'the engine holds the indexes the definitions name');
    }

    private function forget(Database $database, string $key): void
    {
        $database->getAdapter()->deleteAttribute(self::COLLECTION, $key);
        $stored = $database->silent(fn (): Document => $database->getDocument(Database::METADATA, self::COLLECTION));
        /** @var list<Document> $attributes */
        $attributes = $stored->getAttribute(Collection::ATTRIBUTES);
        $stored->setAttribute(Collection::ATTRIBUTES, \array_values(\array_filter($attributes, static fn (Document $attribute): bool => $attribute->getId() !== $key)));
        $database->silent(fn (): Document => $database->updateDocument(Database::METADATA, self::COLLECTION, $stored));
    }

    /**
     * @return list<array<string, mixed>>
     */
    private function definitions(Database $database): array
    {
        return \array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $database->getCollection(self::COLLECTION)->indexes());
    }

    /**
     * @return array<string, list<string>>
     */
    private function indexes(Database $database): array
    {
        $indexes = [];
        foreach ($database->getCollection(self::COLLECTION)->indexes() as $index) {
            if (! \str_starts_with($index->key, '_')) {
                $indexes[$index->key] = $index->attributes;
            }
        }

        return $indexes;
    }

    private function index(Database $database, string $key): Index
    {
        $indexes = \array_values(\array_filter($database->getCollection(self::COLLECTION)->indexes(), static fn (Index $index): bool => $index->key === $key));

        return $indexes[0] ?? $this->fail("the collection has no index {$key}");
    }

    /**
     * @param  list<string|Attribute>  $attributes
     * @param  list<Index>  $indexes
     */
    private function database(Adapter|Database $target, bool $shared, array $attributes, array $indexes): Database
    {
        $database = $target instanceof Database ? $target : new Database($target, new Cache(new None()));
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database->setAuthorization($authorization)->setDatabase('shrink')->setNamespace('shrink_'.\uniqid());
        if ($shared) {
            $database->setSharedTables(true)->setTenant(1);
        }
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: \array_map(static fn (string|Attribute $attribute): Attribute => \is_string($attribute) ? Attribute::string(key: $attribute, size: 64) : $attribute, $attributes),
            indexes: $indexes,
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())],
            documentSecurity: false,
        ));

        return $database;
    }
}
