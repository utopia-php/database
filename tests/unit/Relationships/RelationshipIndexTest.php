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
use Utopia\Database\Attribute\Update as AttributeUpdate;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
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
use Utopia\Query\Schema\IndexType;

final class RelationshipIndexTest extends TestCase
{
    public const string REFUSED = 'book_name';

    private const string JUNCTION = 'Cannot index relationship "%s": its value is stored in a junction collection.';

    private const string RELATED = 'Cannot index relationship "%s": its value is stored on the related collection.';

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
     * @return array<string, array{Closure(Throwable): Adapter, string, string}>
     */
    public static function refusingFlipSides(): array
    {
        $adapters = [
            'memory' => static fn (Throwable $failure): Adapter => new class ($failure) extends Memory {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct();
                }

                #[\Override]
                public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
                {
                    if ($index->key === RelationshipIndexTest::REFUSED && $index->attributes === ['name']) {
                        throw $this->failure;
                    }

                    return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
                }
            },
            'sqlite' => static fn (Throwable $failure): Adapter => new class ($failure) extends SQLite {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct(new PDO('sqlite::memory:'));
                }

                #[\Override]
                public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = [], Event $event = Event::IndexCreate): bool
                {
                    if ($index->key === RelationshipIndexTest::REFUSED && $index->attributes === ['name']) {
                        throw $this->failure;
                    }

                    return parent::createIndex($collection, $index, $indexAttributeTypes, $collation, $event);
                }
            },
        ];

        $sides = [];
        foreach ($adapters as $name => $adapter) {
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

        foreach ([['authors', 'books', self::RELATED], ['books', 'editors', self::JUNCTION], ['authors', 'edited', self::JUNCTION]] as [$collection, $attribute, $message]) {
            $before = $this->indexKeys($database, $collection);

            $this->assertIndexRefused(\sprintf($message, $attribute), fn () => $database->createIndex($collection, Index::key(key: 'by_'.$attribute, attributes: [$attribute])));
            $this->assertIndexRefused(\sprintf($message, $attribute), fn () => $database->createIndex($collection, Index::unique(key: 'with_'.$attribute, attributes: [$attribute, $collection === 'books' ? 'title' : 'name'])));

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

        $this->assertIndexRefused(\sprintf(self::JUNCTION, 'writers'), fn () => $database->createCollection(Collection::create(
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
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author'], lengths: [32, null], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $database->createIndex('books', Index::unique(key: 'year_author', attributes: ['year', 'author']));
        $original = $this->index($database, 'books', 'title_author');
        $this->assertNotNull($original);

        $database->deleteRelationship('books', 'author');

        $this->assertNotContains('author', $this->attributeKeys($database, 'books'));
        $this->assertNull($this->index($database, 'books', 'by_author'), 'an index left with no attributes is deleted');
        $this->assertNull($this->index($database, 'books', '_index_author'));
        $this->assertNull($this->index($database, 'books', 'year_author'), 'a unique index that loses the relationship is deleted, not rebuilt');
        $this->assertSame(['title_author'], $this->indexKeys($database, 'books'));

        $rebuilt = $this->index($database, 'books', 'title_author');
        $this->assertNotNull($rebuilt, 'a composite key index is rebuilt under its key');
        $this->assertSame($original->type, $rebuilt->type);
        $this->assertSame(['title'], $rebuilt->attributes);
        $this->assertSame([$original->lengths[0] ?? null], $rebuilt->lengths, 'the length of the removed attribute is pruned');
        $this->assertSame([OrderDirection::Desc], $rebuilt->orders, 'the order of the removed attribute is pruned');

        if ($this->isPhysical($database)) {
            $this->assertSame(['title'], $this->schemaIndex($database, 'books', 'title_author')?->columns);
            $this->assertNull($this->schemaIndex($database, 'books', 'by_author'));
            $this->assertNull($this->schemaIndex($database, 'books', 'year_author'));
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
    public function testAUniqueIndexThatLosesTheRelationshipIsDroppedOverDuplicateData(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::unique(key: 'title_author', attributes: ['title', 'author']));
        $this->seedAuthors($database);
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Notes', 'author' => 'grace']));

        $database->deleteRelationship('books', 'author');

        $this->assertNotContains('author', $this->attributeKeys($database, 'books'));
        $this->assertSame([], $this->indexKeys($database, 'books'), 'the unique index is dropped although the remaining titles repeat');
        $this->assertSame(2, $database->count('books'), 'the documents are kept');

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'books', 'title_author'));
            $this->assertNotContains('title', $this->schemaIndexedColumns($database, 'books'), 'no index is left on the remaining attribute');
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
    #[DataProvider('twoWayOneToOneSides')]
    public function testAOneWayFlipShrinksEveryChildIndexOnTheChildKey(Closure $adapter, string $collection, string $key): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'by_name', attributes: ['name'], orders: [OrderDirection::Desc]));
        $database->createIndex('authors', Index::key(key: 'book_name', attributes: ['book', 'name'], lengths: [null, 32], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $database->createIndex('authors', Index::key(key: 'by_book', attributes: ['book'], orders: [OrderDirection::Desc]));
        $database->createIndex('authors', Index::unique(key: 'unique_name', attributes: ['name']));
        $this->assertSame(['_index_book', 'by_name', 'book_name', 'by_book', 'unique_name'], $this->indexKeys($database, 'authors'));
        $original = $this->index($database, 'authors', 'book_name');
        $this->assertNotNull($original);

        $database->updateRelationship($collection, $key, new Update(twoWay: false));

        $this->assertFalse($this->relationship($database, 'books', 'author')?->twoWay);
        $this->assertFalse($this->relationship($database, 'authors', 'book')?->twoWay);
        $this->assertSame(['by_name', 'book_name', 'unique_name'], $this->indexKeys($database, 'authors'), 'every child index on the child key is shrunk or dropped in its place, the relationship index included');
        $shrunk = $this->index($database, 'authors', 'book_name');
        $this->assertNotNull($shrunk);
        $this->assertSame(IndexType::Key, $shrunk->type);
        $this->assertSame(['name'], $shrunk->attributes);
        $this->assertSame([$original->lengths[1] ?? null], $shrunk->lengths, 'the length of the child key is pruned');
        $this->assertSame([OrderDirection::Asc], $shrunk->orders, 'the order of the child key is pruned');
        $this->assertSame(['_index_author'], $this->indexKeys($database, 'books'), 'the parent keeps its relationship index');
        $this->assertSame(['author'], $this->index($database, 'books', '_index_author')?->attributes);

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'authors', '_index_book'));
            $this->assertNull($this->schemaIndex($database, 'authors', 'by_book'));
            $this->assertSame(['name'], $this->schemaIndex($database, 'authors', 'book_name')?->columns);
            $this->assertNotContains('book', $this->schemaIndexedColumns($database, 'authors'), 'no index in the schema is left on the child column');
            $this->assertSame(['author'], $this->schemaIndex($database, 'books', '_index_author')?->columns);
        }

        $this->assertSame(128, $database->updateAttribute('authors', 'name', new AttributeUpdate(size: 128))->size, 'an attribute that shared an index with the child key can be altered');

        $this->assertIndexRefused(\sprintf(self::RELATED, 'book'), fn () => $database->createIndex('authors', Index::key(key: 'by_book', attributes: ['book'], orders: [OrderDirection::Desc])));
        $this->assertNull($this->index($database, 'authors', 'by_book'));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAOneWayFlipOfASelfRelationshipShrinksOnlyTheChildKey(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('authors', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'mentor', twoWayKey: 'mentee'));
        $database->createIndex('authors', Index::key(key: 'mentee_name', attributes: ['mentee', 'name']));
        $database->createIndex('authors', Index::key(key: 'mentor_mentee', attributes: ['mentor', 'mentee'], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $this->assertSame(['_index_mentor', '_index_mentee', 'mentee_name', 'mentor_mentee'], $this->indexKeys($database, 'authors'));

        $database->updateRelationship('authors', 'mentor', new Update(twoWay: false));

        $this->assertFalse($this->relationship($database, 'authors', 'mentor')?->twoWay);
        $this->assertFalse($this->relationship($database, 'authors', 'mentee')?->twoWay);
        $this->assertSame(['_index_mentor', 'mentee_name', 'mentor_mentee'], $this->indexKeys($database, 'authors'), 'only the indexes on the child key change, each in its place');
        $this->assertSame(IndexType::Unique, $this->index($database, 'authors', '_index_mentor')?->type);
        $this->assertSame(['mentor'], $this->index($database, 'authors', '_index_mentor')->attributes);
        $this->assertSame(['name'], $this->index($database, 'authors', 'mentee_name')?->attributes);
        $shrunk = $this->index($database, 'authors', 'mentor_mentee');
        $this->assertNotNull($shrunk, 'a key index is not identical to the unique index of the parent key');
        $this->assertSame(IndexType::Key, $shrunk->type);
        $this->assertSame(['mentor'], $shrunk->attributes);
        $this->assertSame([OrderDirection::Desc], $shrunk->orders);

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'authors', '_index_mentee'));
            $this->assertSame(['mentor'], $this->schemaIndex($database, 'authors', '_index_mentor')?->columns);
            $this->assertSame(['name'], $this->schemaIndex($database, 'authors', 'mentee_name')?->columns);
            $this->assertSame(['mentor'], $this->schemaIndex($database, 'authors', 'mentor_mentee')?->columns);
            $this->assertNotContains('mentee', $this->schemaIndexedColumns($database, 'authors'));
        }

        $this->assertIndexRefused(\sprintf(self::RELATED, 'mentee'), fn () => $database->createIndex('authors', Index::key(key: 'by_mentee', attributes: ['mentee'])));
        $this->assertNull($this->index($database, 'authors', 'by_mentee'));
    }

    /**
     * @return array<string, array{Closure(): Adapter, string, string, Update}>
     */
    public static function oneWayFlipRenames(): array
    {
        $renames = [];
        foreach (self::adapters() as $name => [$adapter]) {
            $renames["{$name} renaming the two-way key from the parent"] = [$adapter, 'books', 'author', new Update(twoWayKey: 'work', twoWay: false)];
            $renames["{$name} renaming the key from the child"] = [$adapter, 'authors', 'book', new Update(key: 'work', twoWay: false)];
        }

        return $renames;
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('oneWayFlipRenames')]
    public function testAOneWayFlipThatRenamesTheChildKeyLeavesNoIndexOnIt(Closure $adapter, string $collection, string $key, Update $update): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'book_name', attributes: ['book', 'name']));
        $database->createIndex('authors', Index::key(key: 'by_book', attributes: ['book'], orders: [OrderDirection::Desc]));

        $database->updateRelationship($collection, $key, $update);

        $this->assertContains('work', $this->attributeKeys($database, 'authors'));
        $this->assertNotContains('book', $this->attributeKeys($database, 'authors'));
        $this->assertFalse($this->relationship($database, 'authors', 'work')?->twoWay);
        $this->assertSame(['book_name'], $this->indexKeys($database, 'authors'), 'the relationship index and the index left on nothing are dropped');
        $this->assertSame(['name'], $this->index($database, 'authors', 'book_name')?->attributes);
        foreach ($database->getCollection('authors')->indexes() as $index) {
            $this->assertNotContains('work', $index->attributes, "index {$index->key} must not name the renamed child key");
            $this->assertNotContains('book', $index->attributes, "index {$index->key} must not name the old child key");
        }
        $this->assertSame(['_index_author'], $this->indexKeys($database, 'books'));

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'authors', '_index_book'));
            $this->assertNull($this->schemaIndex($database, 'authors', '_index_work'));
            $this->assertNull($this->schemaIndex($database, 'authors', 'by_book'));
            $this->assertSame(['name'], $this->schemaIndex($database, 'authors', 'book_name')?->columns);
            $this->assertNotContains('book', $this->schemaIndexedColumns($database, 'authors'), 'no index in the schema is left on the child column');
            $this->assertNotContains('work', $this->schemaIndexedColumns($database, 'authors'), 'no index in the schema is left on the child column');
        }

        $this->assertIndexRefused(\sprintf(self::RELATED, 'work'), fn () => $database->createIndex('authors', Index::key(key: 'by_work', attributes: ['work'])));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('twoWayOneToOneSides')]
    public function testAOneWayFlipDropsAChildUniqueIndexOnTheChildKeyOverDuplicateData(Closure $adapter, string $collection, string $key): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'by_name', attributes: ['name'], orders: [OrderDirection::Desc]));
        $database->createIndex('authors', Index::unique(key: 'name_book', attributes: ['name', 'book']));
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('authors', new Document([Document::ID => 'lovelace', 'name' => 'Ada']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Letters', 'author' => 'lovelace']));

        $database->updateRelationship($collection, $key, new Update(twoWay: false));

        $this->assertFalse($this->relationship($database, 'books', 'author')?->twoWay);
        $this->assertFalse($this->relationship($database, 'authors', 'book')?->twoWay);
        $this->assertSame(['by_name'], $this->indexKeys($database, 'authors'), 'the unique index is dropped although the remaining names repeat');
        $this->assertSame(['_index_author'], $this->indexKeys($database, 'books'));
        $this->assertSame(2, $database->count('authors'), 'the documents are kept');

        if ($this->isPhysical($database)) {
            $this->assertNull($this->schemaIndex($database, 'authors', 'name_book'));
            $this->assertNull($this->schemaIndex($database, 'authors', '_index_book'));
            $this->assertSame(['name'], $this->schemaIndex($database, 'authors', 'by_name')?->columns);
        }
    }

    /**
     * @param  Closure(Throwable): Adapter  $adapter
     */
    #[DataProvider('refusingFlipSides')]
    public function testAOneWayFlipWhoseShrunkIndexTheEngineRefusesChangesNothing(Closure $adapter, string $collection, string $key): void
    {
        $failure = new RuntimeException('the shrunk index could not be created');
        $database = $this->database($adapter($failure));
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'by_name', attributes: ['name'], orders: [OrderDirection::Desc]));
        $database->createIndex('authors', Index::unique(key: 'name_book', attributes: ['name', 'book']));
        $database->createIndex('authors', Index::key(key: 'by_book', attributes: ['book'], orders: [OrderDirection::Desc]));
        $database->createIndex('authors', Index::key(key: self::REFUSED, attributes: ['book', 'name'], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('authors', new Document([Document::ID => 'lovelace', 'name' => 'Ada']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Letters', 'author' => 'lovelace']));
        foreach (['ada' => 'notes', 'lovelace' => 'letters'] as $author => $book) {
            $related = $database->getDocument('authors', $author)->getAttribute('book');
            $this->assertInstanceOf(Document::class, $related, "author {$author} stores the book it is related to");
            $this->assertSame($book, $related->getId());
        }
        $authors = $this->indexDefinitions($database, 'authors');
        $books = $this->indexDefinitions($database, 'books');
        $authorsSchema = $this->schemaIndexIds($database, 'authors');
        $booksSchema = $this->schemaIndexIds($database, 'books');

        try {
            $database->updateRelationship($collection, $key, new Update(twoWay: false));
            $this->fail('a shrunk index the engine refuses must fail the flip');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error, 'the adapter failure reaches the caller unchanged, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertTrue($this->relationship($database, 'books', 'author')?->twoWay, 'the parent stays two-way');
        $this->assertTrue($this->relationship($database, 'authors', 'book')?->twoWay, 'the child stays two-way');
        $this->assertSame($authors, $this->indexDefinitions($database, 'authors'), 'every child index is back as it was, in its place');
        $this->assertSame($books, $this->indexDefinitions($database, 'books'));
        $this->assertSame($authorsSchema, $this->schemaIndexIds($database, 'authors'));
        $this->assertSame($booksSchema, $this->schemaIndexIds($database, 'books'));

        if ($this->isPhysical($database)) {
            $this->assertSame(['name', 'book'], $this->schemaIndex($database, 'authors', 'name_book')?->columns, 'the dropped unique index is restored');
            $this->assertSame(['book'], $this->schemaIndex($database, 'authors', 'by_book')?->columns);
            $this->assertSame(['book', 'name'], $this->schemaIndex($database, 'authors', self::REFUSED)?->columns);
            $this->assertSame(['book'], $this->schemaIndex($database, 'authors', '_index_book')?->columns);
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testATwoWayFlipChangesNoIndex(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', key: 'author', twoWayKey: 'book'));
        $database->createIndex('books', Index::key(key: 'author_title', attributes: ['author', 'title']));
        $database->createIndex('authors', Index::key(key: 'by_name', attributes: ['name']));
        $authors = $this->indexDefinitions($database, 'authors');
        $books = $this->indexDefinitions($database, 'books');
        $authorsSchema = $this->schemaIndexIds($database, 'authors');
        $booksSchema = $this->schemaIndexIds($database, 'books');

        $database->updateRelationship('books', 'author', new Update(twoWay: true));

        $this->assertTrue($this->relationship($database, 'books', 'author')?->twoWay);
        $this->assertTrue($this->relationship($database, 'authors', 'book')?->twoWay);
        $this->assertSame($authors, $this->indexDefinitions($database, 'authors'));
        $this->assertSame($books, $this->indexDefinitions($database, 'books'));
        $this->assertSame($authorsSchema, $this->schemaIndexIds($database, 'authors'));
        $this->assertSame($booksSchema, $this->schemaIndexIds($database, 'books'));
    }

    private function assertIndexRefused(string $message, Closure $change): void
    {
        try {
            $change();
            $this->fail("the index must be refused with: {$message}");
        } catch (Throwable $error) {
            $this->assertInstanceOf(IndexException::class, $error, 'the refusal is an index error, got '.$error::class.': '.$error->getMessage());
            $this->assertSame($message, $error->getMessage());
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

    /**
     * @return list<string>
     */
    private function schemaIndexedColumns(Database $database, string $collection): array
    {
        $columns = [];
        foreach ($database->getSchemaIndexes($collection) as $index) {
            \array_push($columns, ...$index->columns);
        }

        return \array_values(\array_unique($columns));
    }

    private function relationship(Database $database, string $collection, string $key): ?Relationship
    {
        foreach ($database->getCollection($collection)->attributes() as $attribute) {
            if ($attribute->key === $key) {
                return $attribute->relationship;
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
            ->setDatabase('relationship_index')
            ->setNamespace('relationship_index_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64), Attribute::integer(key: 'year')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));

        return $database;
    }
}
