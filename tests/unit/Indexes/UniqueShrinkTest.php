<?php

namespace Tests\Unit\Indexes;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\Role;
use Utopia\Database\Storage;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\IndexType;

final class UniqueShrinkTest extends TestCase
{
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
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUniqueIndexLosingARelationshipIsDroppedAndTheKeyIndexKept(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createRelationship('products', Relationship::manyToOne(relatedCollection: 'vendors', key: 'vendor'));
        $database->createIndex('products', Index::unique(key: 'vendor_sku', attributes: ['vendor', 'sku']));
        $database->createIndex('products', Index::key(key: 'by_sku', attributes: ['sku'], lengths: [32], orders: [OrderDirection::Desc]));
        $key = $this->index($database, 'products', 'by_sku');

        $database->deleteRelationship('products', 'vendor');

        $this->assertNull($this->index($database, 'products', 'vendor_sku'), 'a unique index losing an attribute is dropped, never shrunk');
        $this->assertEquals($key, $this->index($database, 'products', 'by_sku'), 'the key index on the attributes left is kept unchanged');
        $this->assertSchemaLacks($database, 'products', 'vendor_sku');
        $this->assertSchemaColumns($database, 'products', 'by_sku', ['sku']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAKeyIndexLosingARelationshipShrinksNextToAUniqueIndexOnTheSameAttributes(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createRelationship('products', Relationship::manyToOne(relatedCollection: 'vendors', key: 'vendor'));
        $database->createIndex('products', Index::key(key: 'vendor_sku', attributes: ['vendor', 'sku']));
        $database->createIndex('products', Index::unique(key: 'unique_sku', attributes: ['sku']));

        $database->deleteRelationship('products', 'vendor');

        $shrunk = $this->index($database, 'products', 'vendor_sku');
        $this->assertSame(IndexType::Key, $shrunk?->type, 'a key index and a unique index are never duplicates of each other');
        $this->assertSame(['sku'], $shrunk->attributes);
        $unique = $this->index($database, 'products', 'unique_sku');
        $this->assertSame(IndexType::Unique, $unique?->type);
        $this->assertSame(['sku'], $unique->attributes);
        $this->assertSchemaColumns($database, 'products', 'vendor_sku', ['sku']);
        $this->assertSchemaColumns($database, 'products', 'unique_sku', ['sku']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAnAttributeDeleteDropsAUniqueIndexTheDataWouldBreakIfShrunk(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createIndex('products', Index::unique(key: 'sku_name', attributes: ['sku', 'name']));
        $database->createDocument('products', new Document([Document::ID => 'first', 'sku' => 'same', 'name' => 'First']));
        $database->createDocument('products', new Document([Document::ID => 'second', 'sku' => 'same', 'name' => 'Second']));

        $database->deleteAttribute('products', 'name');

        $this->assertNotContains('name', $this->attributeKeys($database, 'products'));
        $this->assertNull($this->index($database, 'products', 'sku_name'), 'the unique index is dropped');
        $this->assertSchemaLacks($database, 'products', 'sku_name');
        $this->assertSame('same', $database->getDocument('products', 'second')->getAttribute('sku'), 'the data is kept');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testARelationshipDeleteDropsAUniqueIndexTheDataWouldBreakIfShrunk(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createRelationship('products', Relationship::manyToOne(relatedCollection: 'vendors', key: 'vendor'));
        $database->createIndex('products', Index::unique(key: 'sku_vendor', attributes: ['sku', 'vendor']));
        $this->createVendors($database);
        $database->createDocument('products', new Document([Document::ID => 'first', 'sku' => 'same', 'vendor' => 'north']));
        $database->createDocument('products', new Document([Document::ID => 'second', 'sku' => 'same', 'vendor' => 'south']));

        $database->deleteRelationship('products', 'vendor');

        $this->assertNotContains('vendor', $this->attributeKeys($database, 'products'));
        $this->assertNull($this->index($database, 'products', 'sku_vendor'), 'the unique index is dropped');
        $this->assertSchemaLacks($database, 'products', 'sku_vendor');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testACollectionDeleteDropsAUniqueIndexOfTheRelatedCollectionTheDataWouldBreakIfShrunk(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createRelationship('vendors', Relationship::oneToMany(relatedCollection: 'products', twoWay: true, key: 'products', twoWayKey: 'vendor'));
        $database->createIndex('products', Index::unique(key: 'sku_vendor', attributes: ['sku', 'vendor']));
        $database->createIndex('products', Index::key(key: 'name_vendor', attributes: ['name', 'vendor']));
        $this->createVendors($database);
        $database->createDocument('products', new Document([Document::ID => 'first', 'sku' => 'same', 'name' => 'First', 'vendor' => 'north']));
        $database->createDocument('products', new Document([Document::ID => 'second', 'sku' => 'same', 'name' => 'Second', 'vendor' => 'south']));

        $database->deleteCollection('vendors');

        $this->assertNotContains('vendor', $this->attributeKeys($database, 'products'));
        $this->assertNull($this->index($database, 'products', 'sku_vendor'), 'the unique index of the surviving collection is dropped');
        $this->assertSame(['name'], $this->index($database, 'products', 'name_vendor')?->attributes, 'the key index of the surviving collection shrinks');
        $this->assertSchemaLacks($database, 'products', 'sku_vendor');
        $this->assertSchemaColumns($database, 'products', 'name_vendor', ['name']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAOneWayFlipDropsAUniqueIndexOfTheChildTheDataWouldBreakIfShrunk(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createRelationship('products', Relationship::oneToOne(relatedCollection: 'vendors', twoWay: true, key: 'vendor', twoWayKey: 'product'));
        $database->createIndex('vendors', Index::unique(key: 'label_product', attributes: ['label', 'product'], lengths: [32, null]));
        $database->createDocument('products', new Document([Document::ID => 'first', 'sku' => 'one', 'name' => 'First']));
        $database->createDocument('products', new Document([Document::ID => 'second', 'sku' => 'two', 'name' => 'Second']));
        $database->createDocument('vendors', new Document([Document::ID => 'north', 'label' => 'same', 'product' => 'first']));
        $database->createDocument('vendors', new Document([Document::ID => 'south', 'label' => 'same', 'product' => 'second']));

        $database->updateRelationship('products', 'vendor', new Update(twoWay: false));

        $this->assertFalse($this->attribute($database, 'vendors', 'product')?->relationship?->twoWay, 'the child key is one-way');
        $this->assertNull($this->index($database, 'vendors', 'label_product'), 'the unique index of the child key is dropped');
        $this->assertSchemaLacks($database, 'vendors', 'label_product');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAKeyIndexLosingAnAttributeStillShrinks(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createIndex('products', Index::key(key: 'sku_name', attributes: ['sku', 'name'], lengths: [16, 32], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $database->createDocument('products', new Document([Document::ID => 'first', 'sku' => 'same', 'name' => 'First']));
        $database->createDocument('products', new Document([Document::ID => 'second', 'sku' => 'same', 'name' => 'Second']));

        $database->deleteAttribute('products', 'name');

        $shrunk = $this->index($database, 'products', 'sku_name');
        $this->assertSame(['sku'], $shrunk?->attributes, 'a key index loses the attribute in its place');
        $this->assertSame([16], $shrunk->lengths);
        $this->assertSame([OrderDirection::Desc], $shrunk->orders);
        $this->assertSchemaColumns($database, 'products', 'sku_name', ['sku']);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUniqueIndexLosingAnUndeclaredAttributeIsDropped(Closure $adapter, bool $shared): void
    {
        $database = $this->database($adapter(), $shared);
        $database->createAttribute('products', Attribute::string(key: 'ghost', size: 64));
        $database->createIndex('products', Index::unique(key: 'sku_ghost', attributes: ['sku', 'ghost']));
        $database->createIndex('products', Index::key(key: 'by_name', attributes: ['name']));
        $database->createDocument('products', new Document([Document::ID => 'first', 'sku' => 'same', 'name' => 'First', 'ghost' => 'one']));
        $database->createDocument('products', new Document([Document::ID => 'second', 'sku' => 'same', 'name' => 'Second', 'ghost' => 'two']));
        $this->undeclareAttribute($database, 'products', 'ghost');

        $database->deleteAttribute('products', 'name');

        $this->assertNull($this->index($database, 'products', 'sku_ghost'), 'a unique index losing an undeclared attribute is dropped');
        $this->assertNull($this->index($database, 'products', 'by_name'));
        $this->assertSchemaLacks($database, 'products', 'sku_ghost');
    }

    private function createVendors(Database $database): void
    {
        $database->createDocument('vendors', new Document([Document::ID => 'north', 'label' => 'North']));
        $database->createDocument('vendors', new Document([Document::ID => 'south', 'label' => 'South']));
    }

    private function undeclareAttribute(Database $database, string $collection, string $key): void
    {
        $stored = $database->silent(fn (): Document => $database->getDocument(Database::METADATA, $collection));
        /** @var list<Document> $attributes */
        $attributes = $stored->getAttribute(Collection::ATTRIBUTES);
        $stored->setAttribute(Collection::ATTRIBUTES, \array_values(\array_filter(
            $attributes,
            static fn (Document $attribute): bool => $attribute->getId() !== $key,
        )));
        $database->silent(fn (): Document => $database->updateDocument(Database::METADATA, $collection, $stored));
    }

    /**
     * @param  list<string>  $expected
     */
    private function assertSchemaColumns(Database $database, string $collection, string $key, array $expected): void
    {
        if (! $database->getAdapter()->supports(Capability::SchemaIntrospection)) {
            return;
        }

        $this->assertSame($expected, $this->schemaIndexes($database, $collection)[$key] ?? null, "the engine indexes {$key} on the columns its definition names");
    }

    private function assertSchemaLacks(Database $database, string $collection, string $key): void
    {
        if (! $database->getAdapter()->supports(Capability::SchemaIntrospection)) {
            return;
        }

        $this->assertArrayNotHasKey($key, $this->schemaIndexes($database, $collection), "the engine no longer holds {$key}");
    }

    /**
     * @return array<string, list<string>>
     */
    private function schemaIndexes(Database $database, string $collection): array
    {
        $indexes = [];
        foreach ($database->getSchemaIndexes($collection) as $index) {
            $indexes[$index->name] = \array_values(\array_filter(
                \array_map(\strtolower(...), $index->columns),
                static fn (string $column): bool => $column !== Storage::TENANT,
            ));
        }

        return $indexes;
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

    private function attribute(Database $database, string $collection, string $key): ?Attribute
    {
        foreach ($database->getCollection($collection)->attributes() as $attribute) {
            if ($attribute->key === $key) {
                return $attribute;
            }
        }

        return null;
    }

    /**
     * @return list<string>
     */
    private function attributeKeys(Database $database, string $collection): array
    {
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection($collection)->attributes());
    }

    /**
     * @return list<string>
     */
    private static function permissions(): array
    {
        return [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
    }

    private function database(Adapter $adapter, bool $shared): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setAuthorization($authorization)
            ->setDatabase('unique_shrink')
            ->setNamespace('unique_shrink_'.\uniqid());
        if ($shared) {
            $database->setSharedTables(true)->setTenant(1);
        }
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'products', attributes: [
            Attribute::string(key: 'sku', size: 64),
            Attribute::string(key: 'name', size: 64),
        ], permissions: self::permissions(), documentSecurity: false));
        $database->createCollection(Collection::create(id: 'vendors', attributes: [
            Attribute::string(key: 'label', size: 64),
        ], permissions: self::permissions(), documentSecurity: false));

        return $database;
    }
}
