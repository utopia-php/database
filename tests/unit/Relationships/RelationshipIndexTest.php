<?php

namespace Tests\Unit\Relationships;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Throwable;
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
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\RelationshipSide;
use Utopia\Database\Role;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;

final class RelationshipIndexTest extends TestCase
{
    private const string NO_VALUE = 'Index attribute "%s" is a relationship that stores no value on this collection';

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
     * @return array<string, array{Closure(): Adapter, string, string}>
     */
    public static function twoWayOneToOneSides(): array
    {
        $sides = [];
        foreach (self::adapters() as $name => [$adapter]) {
            $sides["{$name} from the parent"] = [$adapter, 'books', 'author'];
            $sides["{$name} from the child"] = [$adapter, 'authors', 'book'];
        }

        return $sides;
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUniqueIndexOverTwoRelationshipsRefusesADuplicatePair(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createCollection(Collection::create(id: 'products', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'lines', attributes: [Attribute::integer(key: 'quantity')], permissions: self::permissions()));
        $database->createRelationship('lines', Relationship::manyToOne(relatedCollection: 'books', key: 'order'));
        $database->createRelationship('lines', Relationship::manyToOne(relatedCollection: 'products', key: 'product'));
        $database->createIndex('lines', Index::unique(key: 'order_product', attributes: ['order', 'product']));

        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes']));
        $database->createDocument('products', new Document([Document::ID => 'pen', 'name' => 'Pen']));
        $database->createDocument('products', new Document([Document::ID => 'ink', 'name' => 'Ink']));
        $database->createDocument('lines', new Document([Document::ID => 'first', 'quantity' => 1, 'order' => 'notes', 'product' => 'pen']));
        $database->createDocument('lines', new Document([Document::ID => 'second', 'quantity' => 1, 'order' => 'notes', 'product' => 'ink']));

        $this->assertDuplicateRefused(fn () => $database->createDocument('lines', new Document([Document::ID => 'third', 'quantity' => 2, 'order' => 'notes', 'product' => 'pen'])));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUniqueIndexOverARelationshipAndAStringRefusesADuplicate(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::unique(key: 'author_title', attributes: ['author', 'title']));
        $this->seedAuthors($database);

        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Notes', 'author' => 'grace']));

        $this->assertDuplicateRefused(fn () => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'author' => 'ada'])));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testCreatingAnIndexOnASideWithoutAValueIsRefused(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'books'));
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'authors', twoWay: true, key: 'editors', twoWayKey: 'edited'));

        foreach ([['authors', 'books'], ['books', 'editors'], ['authors', 'edited']] as [$collection, $attribute]) {
            $before = $this->indexKeys($database, $collection);

            $this->assertNoValueRefused($attribute, fn () => $database->createIndex($collection, Index::key(key: 'by_'.$attribute, attributes: [$attribute])));
            $this->assertNoValueRefused($attribute, fn () => $database->createIndex($collection, Index::unique(key: 'with_'.$attribute, attributes: [$attribute, $collection === 'books' ? 'title' : 'name'])));

            $this->assertSame($before, $this->indexKeys($database, $collection), "a refused index on {$collection}.{$attribute} must not be stored");
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testCreatingACollectionWithAnIndexOnASideWithoutAValueIsRefused(Closure $adapter): void
    {
        $database = $this->database($adapter());

        $this->assertNoValueRefused('writers', fn () => $database->createCollection(Collection::create(
            id: 'shelves',
            attributes: [
                Attribute::string(key: 'label', size: 64),
                Attribute::relationship('writers', Relationship::manyToMany(relatedCollection: 'authors', twoWayKey: 'shelves'), RelationshipSide::Parent),
            ],
            indexes: [Index::key(key: 'by_writers', attributes: ['label', 'writers'])],
            permissions: self::permissions(),
        )));

        $this->assertNull($database->silent(fn () => $database->findCollection('shelves')), 'a refused collection must not be created');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testDeletingARelationshipPrunesItFromTheIndexes(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::key(key: 'by_author', attributes: ['author'], orders: [OrderDirection::Desc]));
        $database->createIndex('books', Index::unique(key: 'title_author', attributes: ['title', 'author'], lengths: [32, null], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $original = $this->index($database, 'books', 'title_author');
        $this->assertNotNull($original);

        $database->deleteRelationship('books', 'author');

        $this->assertNotContains('author', $this->attributeKeys($database, 'books'));
        $this->assertNull($this->index($database, 'books', 'by_author'), 'an index left with no attributes is deleted');
        $this->assertNull($this->index($database, 'books', '_index_author'));

        $rebuilt = $this->index($database, 'books', 'title_author');
        $this->assertNotNull($rebuilt, 'a composite index is rebuilt under its key');
        $this->assertSame($original->type, $rebuilt->type);
        $this->assertSame(['title'], $rebuilt->attributes);
        $this->assertSame([$original->lengths[0] ?? null], $rebuilt->lengths, 'the length of the removed attribute is pruned');
        $this->assertSame([OrderDirection::Desc], $rebuilt->orders, 'the order of the removed attribute is pruned');

        if ($this->isPhysical($database)) {
            $this->assertSame(['title'], $this->schemaIndex($database, 'books', 'title_author')?->columns);
            $this->assertNull($this->schemaIndex($database, 'books', 'by_author'));
        }

        $database->createIndex('books', Index::key(key: 'by_author', attributes: ['year']));
        $this->assertSame(['year'], $this->index($database, 'books', 'by_author')?->attributes, 'the key of a deleted index can be reused');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAPrunedIndexIdenticalToAnotherIsDeleted(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::key(key: 'by_title', attributes: ['title'], orders: [OrderDirection::Asc]));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author'], orders: [OrderDirection::Asc, OrderDirection::Asc]));
        $database->createIndex('books', Index::key(key: 'title_desc_author', attributes: ['title', 'author'], orders: [OrderDirection::Desc, OrderDirection::Asc]));

        $database->deleteRelationship('books', 'author');

        $this->assertNull($this->index($database, 'books', 'title_author'), 'a pruned index with the attributes and orders of another is deleted');
        $kept = $this->index($database, 'books', 'by_title');
        $this->assertNotNull($kept, 'the index the pruned one matched is kept');
        $this->assertSame(['title'], $kept->attributes);
        $this->assertSame([OrderDirection::Asc], $kept->orders);

        $differentOrder = $this->index($database, 'books', 'title_desc_author');
        $this->assertNotNull($differentOrder, 'a pruned index whose orders differ is rebuilt');
        $this->assertSame(['title'], $differentOrder->attributes);
        $this->assertSame([OrderDirection::Desc], $differentOrder->orders);

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'books', 'title_author'));
            $this->assertSame(['title'], $this->schemaIndex($database, 'books', 'title_desc_author')?->columns);
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAPrunedUniqueIndexTheDataViolatesFailsTheDelete(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::unique(key: 'title_author', attributes: ['title', 'author']));
        $this->seedAuthors($database);
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Notes', 'author' => 'grace']));
        $schemaIndexes = $this->schemaIndexIds($database, 'books');

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a pruned unique index the data violates must fail the delete');
        } catch (Throwable $error) {
            $this->assertInstanceOf(DuplicateException::class, $error, 'the violation is reported as a duplicate, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertContains('author', $this->attributeKeys($database, 'books'));
        $this->assertContains('books', $this->attributeKeys($database, 'authors'));
        $this->assertSame(['title', 'author'], $this->index($database, 'books', 'title_author')?->attributes, 'the original index is restored');
        $this->assertSame(['author'], $this->index($database, 'books', '_index_author')?->attributes);
        $this->assertSame($schemaIndexes, $this->schemaIndexIds($database, 'books'));

        if ($this->isPhysical($database)) {
            $this->assertSame(['title', 'author'], $this->schemaIndex($database, 'books', 'title_author')?->columns);
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('twoWayOneToOneSides')]
    public function testDeletingATwoWayOneToOnePrunesBothCollections(Closure $adapter, string $collection, string $key): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('authors', Index::key(key: 'name_book', attributes: ['name', 'book']));

        $database->deleteRelationship($collection, $key);

        $this->assertNotContains('author', $this->attributeKeys($database, 'books'));
        $this->assertNotContains('book', $this->attributeKeys($database, 'authors'));
        $this->assertSame(['title'], $this->index($database, 'books', 'title_author')?->attributes, 'the parent index is pruned');
        $this->assertSame(['name'], $this->index($database, 'authors', 'name_book')?->attributes, 'the child index is pruned');

        if ($this->isPhysical($database)) {
            $this->assertSame(['title'], $this->schemaIndex($database, 'books', 'title_author')?->columns);
            $this->assertSame(['name'], $this->schemaIndex($database, 'authors', 'name_book')?->columns);
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testDeletingACollectionDropsItsIndexesAndPrunesTheRelatedCollection(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('books', Index::unique(key: 'author_title', attributes: ['author', 'title']));
        $database->createIndex('authors', Index::key(key: 'name_book', attributes: ['name', 'book']));
        $this->seedAuthors($database);
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Notes', 'author' => 'grace']));

        $database->deleteCollection('books');

        $this->assertNull($database->silent(fn () => $database->findCollection('books')), 'the collection is deleted although a pruned index on it would be violated');
        $this->assertNotContains('book', $this->attributeKeys($database, 'authors'));
        $this->assertSame(['name'], $this->index($database, 'authors', 'name_book')?->attributes, 'the surviving related collection is pruned');

        if ($this->isPhysical($database)) {
            $this->assertSame(['name'], $this->schemaIndex($database, 'authors', 'name_book')?->columns);
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testRenamingARelationshipRenamesItInTheIndexes(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::unique(key: 'author_title', attributes: ['author', 'title']));
        $this->seedAuthors($database);

        $database->updateRelationship('books', 'author', new Update(key: 'writer'));

        $this->assertSame(['writer', 'title'], $this->index($database, 'books', 'author_title')?->attributes);

        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'writer' => 'ada']));
        $this->assertDuplicateRefused(fn () => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'writer' => 'ada'])));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testRenamingATwoWayKeyFromTheParentRenamesItInTheChildIndexes(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('authors', Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'books', twoWayKey: 'author'));
        $database->createIndex('books', Index::unique(key: 'author_title', attributes: ['author', 'title']));
        $this->seedAuthors($database);

        $database->updateRelationship('authors', 'books', new Update(twoWayKey: 'writer'));

        $this->assertSame(['writer', 'title'], $this->index($database, 'books', 'author_title')?->attributes);

        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'writer' => 'ada']));
        $this->assertDuplicateRefused(fn () => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'writer' => 'ada'])));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testATwoWayFlipKeepsTheChildIndexWorkingAndRefusesNewOnes(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'book_name', attributes: ['book', 'name']));

        $database->updateRelationship('books', 'author', new Update(twoWay: false));

        $this->assertSame(['book', 'name'], $this->index($database, 'authors', 'book_name')?->attributes, 'a flip does not prune the child index');
        $this->assertSame(128, $database->updateAttribute('authors', 'name', new AttributeUpdate(size: 128))->size, 'a stored index on a side without a value must not block an attribute update');

        $this->assertNoValueRefused('book', fn () => $database->createIndex('authors', Index::key(key: 'by_book', attributes: ['book'], orders: [OrderDirection::Desc])));
        $this->assertNull($this->index($database, 'authors', 'by_book'));
    }

    private function assertNoValueRefused(string $attribute, Closure $change): void
    {
        try {
            $change();
            $this->fail("an index on {$attribute}, a side that stores no value, must be refused");
        } catch (Throwable $error) {
            $this->assertInstanceOf(IndexException::class, $error, 'the refusal is an index error, got '.$error::class.': '.$error->getMessage());
            $this->assertSame(\sprintf(self::NO_VALUE, $attribute), $error->getMessage());
        }
    }

    private function assertDuplicateRefused(Closure $create): void
    {
        try {
            $create();
            $this->fail('a duplicate of a unique index must be refused');
        } catch (Throwable $error) {
            $this->assertInstanceOf(DuplicateException::class, $error, 'the refusal is a duplicate, got '.$error::class.': '.$error->getMessage());
        }
    }

    private function seedAuthors(Database $database): void
    {
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('authors', new Document([Document::ID => 'grace', 'name' => 'Grace']));
    }

    private function isPhysical(Database $database): bool
    {
        return $database->getAdapter() instanceof SQLite;
    }

    private function schemaIndex(Database $database, string $collection, string $key): ?SchemaIndex
    {
        foreach ($database->getSchemaIndexes($collection) as $index) {
            if ($index->name === $key) {
                return $index;
            }
        }

        return null;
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
     * @return list<string>
     */
    private function attributeKeys(Database $database, string $collection): array
    {
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection($collection)->attributes());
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
     * @return list<string>
     */
    private function indexKeys(Database $database, string $collection): array
    {
        return \array_map(static fn (Index $index): string => $index->key, $database->getCollection($collection)->indexes());
    }

    /**
     * @return list<string>
     */
    private static function permissions(): array
    {
        return [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())];
    }

    private function database(Adapter $adapter): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setAuthorization($authorization)
            ->setDatabase('relationship_index')
            ->setNamespace('relationship_index_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64), Attribute::integer(key: 'year')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));

        return $database;
    }
}
