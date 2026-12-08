<?php

namespace Tests\Unit\Relationships;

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
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\IndexType;

final class RelationshipIndexIdentityTest extends TestCase
{
    public const string REFUSED = 'author_title';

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
     * @return array<string, array{Closure(Throwable): Adapter}>
     */
    public static function refusingAdapters(): array
    {
        return [
            'memory' => [static fn (Throwable $failure): Adapter => new class ($failure) extends Memory {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct();
                }

                #[\Override]
                public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
                {
                    if ($index->key === RelationshipIndexIdentityTest::REFUSED && $index->attributes === ['title']) {
                        throw $this->failure;
                    }

                    return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
                }
            }],
            'sqlite' => [static fn (Throwable $failure): Adapter => new class ($failure) extends SQLite {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct(new PDO('sqlite::memory:'));
                }

                #[\Override]
                public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = [], Event $event = Event::IndexCreate): bool
                {
                    if ($index->key === RelationshipIndexIdentityTest::REFUSED && $index->attributes === ['title']) {
                        throw $this->failure;
                    }

                    return parent::createIndex($collection, $index, $indexAttributeTypes, $collation, $event);
                }
            }],
        ];
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAUniqueIndexThatLosesARelationshipIsDroppedBesideTheKeyIndexOfAnother(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'shelves', key: 'shelf'));
        $database->createIndex('books', Index::unique(key: 'author_shelf', attributes: ['author', 'shelf']));
        $this->assertSame(IndexType::Key, $this->index($database, 'books', '_index_author')?->type);

        $database->deleteRelationship('books', 'shelf');

        $this->assertNull($this->index($database, 'books', 'author_shelf'), 'a unique index that loses an attribute is dropped, not shrunk into a stricter one');
        $this->assertSame(['_index_author'], $this->indexKeys($database, 'books'));
        $this->assertSame(IndexType::Key, $this->index($database, 'books', '_index_author')?->type);

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'books', 'author_shelf'));
            $this->assertSame(['author'], $this->schemaIndex($database, 'books', '_index_author')?->columns);
        }

        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Letters', 'author' => 'ada']));
        $this->assertSame(2, $database->count('books'), 'no unique index is left on the remaining relationship');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAPrunedKeyIndexOnTheAttributesOfARelationshipUniqueIndexIsRebuilt(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', key: 'author'));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'shelves', key: 'shelf'));
        $database->createIndex('books', Index::key(key: 'author_shelf', attributes: ['author', 'shelf']));
        $this->assertSame(IndexType::Unique, $this->index($database, 'books', '_index_author')?->type);

        $database->deleteRelationship('books', 'shelf');

        $this->assertSame(['_index_author', 'author_shelf'], $this->indexKeys($database, 'books'), 'a key index is not identical to the unique index of a relationship');
        $rebuilt = $this->index($database, 'books', 'author_shelf');
        $this->assertNotNull($rebuilt);
        $this->assertSame(IndexType::Key, $rebuilt->type);
        $this->assertSame(['author'], $rebuilt->attributes);
        $kept = $this->index($database, 'books', '_index_author');
        $this->assertNotNull($kept, 'the relationship index is kept');
        $this->assertSame(IndexType::Unique, $kept->type);
        $this->assertSame(['author'], $kept->attributes);

        if ($this->isPhysical($database)) {
            $this->assertSame(['author'], $this->schemaIndex($database, 'books', 'author_shelf')?->columns);
            $this->assertSame(['author'], $this->schemaIndex($database, 'books', '_index_author')?->columns);
        }

        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $this->assertDuplicateRefused(fn () => $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Letters', 'author' => 'ada'])));
    }

    /**
     * @return array<string, array{Closure(): Adapter, list<OrderDirection>}>
     */
    public static function relationshipKeyIndexOrders(): array
    {
        $cases = [];
        foreach (self::adapters() as $name => [$adapter]) {
            $cases["{$name} without orders"] = [$adapter, []];
            $cases["{$name} in ascending order"] = [$adapter, [OrderDirection::Asc, OrderDirection::Asc]];
        }

        return $cases;
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  list<OrderDirection>  $orders
     */
    #[DataProvider('relationshipKeyIndexOrders')]
    public function testAPrunedIndexIdenticalToTheKeyIndexOfARelationshipIsDeleted(Closure $adapter, array $orders): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'shelves', key: 'shelf'));
        $database->createIndex('books', Index::key(key: 'author_shelf', attributes: ['author', 'shelf'], orders: $orders));
        $this->assertSame(['_index_author', '_index_shelf', 'author_shelf'], $this->indexKeys($database, 'books'));

        $database->deleteRelationship('books', 'shelf');

        $this->assertNull($this->index($database, 'books', 'author_shelf'), 'a pruned index identical to the key index of a relationship is deleted');
        $this->assertSame(['_index_author'], $this->indexKeys($database, 'books'));
        $kept = $this->index($database, 'books', '_index_author');
        $this->assertNotNull($kept);
        $this->assertSame(IndexType::Key, $kept->type);
        $this->assertSame(['author'], $kept->attributes);

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'books', 'author_shelf'));
            $this->assertSame(['author'], $this->schemaIndex($database, 'books', '_index_author')?->columns);
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAMissingOrderIsIdenticalToAnAscendingOne(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::key(key: 'by_title', attributes: ['title']));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author'], orders: [OrderDirection::Asc, OrderDirection::Desc]));
        $database->createIndex('books', Index::key(key: 'by_year', attributes: ['year'], orders: [OrderDirection::Asc]));
        $database->createIndex('books', Index::key(key: 'year_author', attributes: ['year', 'author']));
        $database->createIndex('books', Index::key(key: 'year_desc_author', attributes: ['year', 'author'], orders: [OrderDirection::Desc]));

        $database->deleteRelationship('books', 'author');

        $this->assertNull($this->index($database, 'books', 'title_author'), 'an ascending order is identical to no order');
        $this->assertNull($this->index($database, 'books', 'year_author'), 'no order is identical to an ascending order');
        $this->assertSame(['by_title', 'by_year', 'year_desc_author'], $this->indexKeys($database, 'books'));
        $this->assertSame([], $this->index($database, 'books', 'by_title')?->orders);
        $this->assertSame([OrderDirection::Asc], $this->index($database, 'books', 'by_year')?->orders);
        $differentOrder = $this->index($database, 'books', 'year_desc_author');
        $this->assertNotNull($differentOrder, 'a descending order is not identical to no order');
        $this->assertSame(['year'], $differentOrder->attributes);
        $this->assertSame([OrderDirection::Desc], $differentOrder->orders);

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'books', 'title_author'));
            $this->assertNull($this->schemaIndex($database, 'books', 'year_author'));
            $this->assertSame(['year'], $this->schemaIndex($database, 'books', 'year_desc_author')?->columns);
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAPrunedIndexOfAnotherTypeThanAnIndexOnTheSameAttributesIsRebuilt(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::fulltext(key: 'search', attributes: ['title']));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));

        $database->deleteRelationship('books', 'author');

        $search = $this->index($database, 'books', 'search');
        $this->assertSame(IndexType::Fulltext, $search?->type);
        $this->assertSame(['title'], $search->attributes);

        $rebuilt = $this->index($database, 'books', 'title_author');
        $this->assertNotNull($rebuilt, 'a key index is not identical to a fulltext index on the same attributes');
        $this->assertSame(IndexType::Key, $rebuilt->type);
        $this->assertSame(['title'], $rebuilt->attributes);
        $this->assertSame(['search', 'title_author'], $this->indexKeys($database, 'books'));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testARebuiltIndexKeepsItsPosition(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('books', Index::key(key: 'by_title', attributes: ['title']));
        $database->createIndex('books', Index::key(key: 'year_author', attributes: ['year', 'author'], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $database->createIndex('books', Index::key(key: 'by_author', attributes: ['author'], orders: [OrderDirection::Desc]));
        $database->createIndex('books', Index::key(key: 'author_title', attributes: ['author', 'title'], orders: [OrderDirection::Asc, OrderDirection::Desc]));
        $database->createIndex('books', Index::key(key: 'by_year', attributes: ['year'], orders: [OrderDirection::Asc]));
        $database->createIndex('authors', Index::key(key: 'book_name', attributes: ['book', 'name']));
        $database->createIndex('authors', Index::key(key: 'by_name_desc', attributes: ['name'], orders: [OrderDirection::Desc]));
        $this->assertSame(['_index_author', 'by_title', 'year_author', 'by_author', 'author_title', 'by_year'], $this->indexKeys($database, 'books'));

        $database->deleteRelationship('books', 'author');

        $this->assertSame(['by_title', 'year_author', 'author_title', 'by_year'], $this->indexKeys($database, 'books'), 'each rebuilt index stays where it was');
        $this->assertSame(['book_name', 'by_name_desc'], $this->indexKeys($database, 'authors'), 'a rebuilt index on the related collection stays where it was');
        $rebuilt = $this->index($database, 'books', 'author_title');
        $this->assertNotNull($rebuilt);
        $this->assertSame(['title'], $rebuilt->attributes);
        $this->assertSame([OrderDirection::Desc], $rebuilt->orders);
        $this->assertSame(['name'], $this->index($database, 'authors', 'book_name')?->attributes);
    }

    /**
     * @param  Closure(Throwable): Adapter  $adapter
     */
    #[DataProvider('refusingAdapters')]
    public function testAFailedRebuildRestoresTheIndexesInTheirOrder(Closure $adapter): void
    {
        $failure = new RuntimeException('the shrunk index could not be created');
        $database = $this->database($adapter($failure));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::key(key: 'by_author', attributes: ['author'], orders: [OrderDirection::Desc]));
        $database->createIndex('books', Index::unique(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('books', Index::key(key: 'by_year', attributes: ['year']));
        $database->createIndex('books', Index::key(key: self::REFUSED, attributes: ['author', 'title'], orders: [OrderDirection::Asc, OrderDirection::Desc]));
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('authors', new Document([Document::ID => 'grace', 'name' => 'Grace']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Notes', 'author' => 'grace']));
        $indexes = $this->indexDefinitions($database, 'books');

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a pruned index the engine refuses must fail the delete');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error, 'the adapter failure reaches the caller unchanged, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertSame($indexes, $this->indexDefinitions($database, 'books'), 'every index is back as it was, in its place');
        $this->assertSame(['_index_author', 'by_author', 'title_author', 'by_year', self::REFUSED], $this->indexKeys($database, 'books'));

        if ($this->isPhysical($database)) {
            $this->assertSame(['author'], $this->schemaIndex($database, 'books', 'by_author')?->columns);
            $this->assertSame(['title', 'author'], $this->schemaIndex($database, 'books', 'title_author')?->columns, 'the dropped unique index is restored in the schema');
            $this->assertSame(['author', 'title'], $this->schemaIndex($database, 'books', self::REFUSED)?->columns);
        }
        $this->assertDuplicateRefused(fn () => $database->createDocument('books', new Document([Document::ID => 'copy', 'title' => 'Notes', 'author' => 'ada'])));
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
     * @return list<array<string, mixed>>
     */
    private function indexDefinitions(Database $database, string $collection): array
    {
        return \array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $database->getCollection($collection)->indexes());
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
            ->setDatabase('relationship_index_identity')
            ->setNamespace('relationship_index_identity_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64), Attribute::integer(key: 'year')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'shelves', attributes: [Attribute::string(key: 'label', size: 64)], permissions: self::permissions()));

        return $database;
    }
}
