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
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Role;
use Utopia\Database\Schema\Column as SchemaColumn;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\IndexType;

final class RelatedCollectionDeleteTest extends TestCase
{
    public const string REFUSED = 'writer_title_year';

    private const array ATTRIBUTES = [
        'books' => ['title', 'year'],
        'authors' => ['name', 'born'],
    ];

    private const array KEYS = [
        'books' => 'author',
        'authors' => 'books',
    ];

    /**
     * @return array<string, Closure(): Adapter>
     */
    private static function adapters(): array
    {
        return [
            'memory' => static fn (): Adapter => new Memory(),
            'sqlite' => static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')),
        ];
    }

    /**
     * @return array<string, array{Closure(): Adapter, Relationship}>
     */
    public static function oneWayRelationships(): array
    {
        $relationships = [
            'many to one' => Relationship::manyToOne(relatedCollection: 'authors', key: 'author'),
            'one to one' => Relationship::oneToOne(relatedCollection: 'authors', key: 'author'),
        ];

        $cases = [];
        foreach (self::adapters() as $adapterName => $adapter) {
            foreach ($relationships as $relationshipName => $relationship) {
                $cases["{$adapterName} {$relationshipName}"] = [$adapter, $relationship];
            }
        }

        return $cases;
    }

    /**
     * @return array<string, array{Closure(): Adapter, Relationship, RelationshipSide}>
     */
    public static function cascades(): array
    {
        $cases = [];
        foreach (self::adapters() as $adapterName => $adapter) {
            foreach (RelationshipType::cases() as $type) {
                foreach ([true, false] as $twoWay) {
                    foreach (RelationshipSide::cases() as $deleted) {
                        $relationship = self::relationship($type, $twoWay);
                        $direction = $twoWay ? 'two way' : 'one way';
                        $cases["{$adapterName} {$type->value} {$direction} deleting the {$deleted->value}"] = [$adapter, $relationship, $deleted];
                    }
                }
            }
        }

        return $cases;
    }

    /**
     * @return array<string, array{Closure(): Adapter, Relationship, string}>
     */
    public static function selfRelationships(): array
    {
        $relationships = [
            'one to one' => [Relationship::oneToOne(relatedCollection: 'nodes', twoWay: true, key: 'next', twoWayKey: 'previous'), 'next'],
            'one to many' => [Relationship::oneToMany(relatedCollection: 'nodes', twoWay: true, key: 'children', twoWayKey: 'parent'), 'parent'],
            'many to one' => [Relationship::manyToOne(relatedCollection: 'nodes', twoWay: true, key: 'parent', twoWayKey: 'children'), 'parent'],
        ];

        $cases = [];
        foreach (self::adapters() as $adapterName => $adapter) {
            foreach ($relationships as $relationshipName => [$relationship, $valued]) {
                $cases["{$adapterName} {$relationshipName}"] = [$adapter, $relationship, $valued];
            }
        }

        return $cases;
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
                    if ($index->key === RelatedCollectionDeleteTest::REFUSED && $index->attributes === ['title', 'year']) {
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
                    if ($index->key === RelatedCollectionDeleteTest::REFUSED && $index->attributes === ['title', 'year']) {
                        throw $this->failure;
                    }

                    return parent::createIndex($collection, $index, $indexAttributeTypes, $collation, $event);
                }
            }],
        ];
    }

    /**
     * @return array<string, array{Closure(): Adapter}>
     */
    public static function adapterCases(): array
    {
        return \array_map(static fn (Closure $adapter): array => [$adapter], self::adapters());
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('oneWayRelationships')]
    public function testDeletingTheRelatedCollectionDropsTheKeyAndItsUniqueIndexesFromTheParent(Closure $adapter, Relationship $relationship): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', $relationship);
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('books', Index::unique(key: 'author_year', attributes: ['author', 'year']));
        $database->createDocument('books', new Document([Document::ID => 'one', 'title' => 'One', 'year' => 2000, Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('books', new Document([Document::ID => 'two', 'title' => 'Two', 'year' => 2000, Document::PERMISSIONS => self::permissions()]));

        $database->deleteCollection('authors');

        $this->assertNull($database->silent(fn () => $database->findCollection('authors')));
        $this->assertSame(['title', 'year'], $this->attributeKeys($database, 'books'));
        $this->assertSame(['title_author'], $this->indexKeys($database, 'books'), 'the relationship index and the unique index on the key are deleted, the key index shrunk');
        $this->assertSame(['title'], $this->index($database, 'books', 'title_author')?->attributes);
        $this->assertSame(2, $database->count('books'), 'the documents whose remaining values repeat are kept');

        if ($this->isPhysical($database)) {
            $this->assertNotContains('author', $this->schemaColumns($database, 'books'), 'the relationship column is dropped from the parent');
            $this->assertNull($this->schemaIndex($database, 'books', '_index_author'));
            $this->assertSame(['title'], $this->schemaIndex($database, 'books', 'title_author')?->columns);
            $this->assertNull($this->schemaIndex($database, 'books', 'author_year'), 'the unique index leaves the schema');
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('cascades')]
    public function testTheSurvivingCollectionLosesTheRelationshipShrinksItsKeyIndexesAndDropsItsUniqueIndexes(Closure $adapter, Relationship $relationship, RelationshipSide $deleted): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', $relationship);

        [$deletedCollection, $survivor, $survivorSide] = $deleted === RelationshipSide::Parent
            ? ['books', 'authors', RelationshipSide::Child]
            : ['authors', 'books', RelationshipSide::Parent];
        $key = self::KEYS[$survivor];
        [$first, $second] = self::ATTRIBUTES[$survivor];
        $hasColumn = $relationship->hasColumn($survivorSide);

        $this->assertContains($key, $this->attributeKeys($database, $survivor), 'every relationship stores an attribute on both collections');

        if ($hasColumn) {
            $database->createIndex($survivor, Index::key(key: 'with_relationship', attributes: [$key, $second], orders: [OrderDirection::Desc, OrderDirection::Asc]));
        }
        $database->createIndex($survivor, Index::key(key: 'by_first', attributes: [$first]));
        if ($hasColumn) {
            $database->createIndex($survivor, Index::unique(key: 'unique_relationship', attributes: [$first, $key], lengths: [32, null]));
        }

        $database->deleteCollection($deletedCollection);

        $this->assertNull($database->silent(fn () => $database->findCollection($deletedCollection)), 'the deleted collection is gone');
        $this->assertSame([$survivor], $this->collectionIds($database), 'no junction or other collection is left behind');
        $this->assertSame(self::ATTRIBUTES[$survivor], $this->attributeKeys($database, $survivor), 'the survivor has no relationship attribute');
        $this->assertSame([], \array_values(\array_filter($this->indexKeys($database, $survivor), static fn (string $index): bool => \str_starts_with($index, '_index_'))), 'the survivor has no relationship index');

        if ($hasColumn) {
            $this->assertSame(['with_relationship', 'by_first'], $this->indexKeys($database, $survivor), 'the key indexes are shrunk in place and the unique index dropped');
            $shrunk = $this->index($database, $survivor, 'with_relationship');
            $this->assertNotNull($shrunk);
            $this->assertSame([$second], $shrunk->attributes);
            $this->assertSame([OrderDirection::Asc], $shrunk->orders, 'the order of the remaining attribute is kept');
            $this->assertSame([$first], $this->index($database, $survivor, 'by_first')?->attributes);
        } else {
            $this->assertSame(['by_first'], $this->indexKeys($database, $survivor), 'a survivor without a column keeps its indexes');
            $this->assertSame([$first], $this->index($database, $survivor, 'by_first')?->attributes);
        }

        if ($this->isPhysical($database)) {
            $this->assertSame(self::ATTRIBUTES[$survivor], $this->schemaColumns($database, $survivor), 'the survivor has no relationship column');
            $this->assertNull($this->schemaIndex($database, $survivor, '_index_'.$key));
            $this->assertSame([$first], $this->schemaIndex($database, $survivor, 'by_first')?->columns);
            if ($hasColumn) {
                $this->assertSame([$second], $this->schemaIndex($database, $survivor, 'with_relationship')?->columns);
                $this->assertNull($this->schemaIndex($database, $survivor, 'unique_relationship'), 'the unique index leaves the schema');
            }
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapterCases')]
    public function testTwoRelationshipsIntoOneCollectionShrinkItsIndexTwice(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('authors', Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'written', twoWayKey: 'writer'));
        $database->createRelationship('authors', Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'edited', twoWayKey: 'editor'));
        $database->createIndex('books', Index::key(key: 'writer_editor_title', attributes: ['writer', 'editor', 'title']));
        $database->createIndex('books', Index::unique(key: 'writer_editor_year', attributes: ['writer', 'editor', 'year']));
        $database->createIndex('books', Index::key(key: 'by_year', attributes: ['year']));

        $database->deleteCollection('authors');

        $this->assertSame(['books'], $this->collectionIds($database));
        $this->assertSame(['title', 'year'], $this->attributeKeys($database, 'books'));
        $this->assertSame(['writer_editor_title', 'by_year'], $this->indexKeys($database, 'books'), 'both relationship indexes and the unique index are deleted and the key indexes kept in order');
        $shrunk = $this->index($database, 'books', 'writer_editor_title');
        $this->assertNotNull($shrunk);
        $this->assertSame(['title'], $shrunk->attributes, 'both relationship keys leave the key index');
        $this->assertSame(IndexType::Key, $shrunk->type);

        if ($this->isPhysical($database)) {
            $this->assertSame(['title', 'year'], $this->schemaColumns($database, 'books'));
            $this->assertSame(['title'], $this->schemaIndex($database, 'books', 'writer_editor_title')?->columns);
            $this->assertNull($this->schemaIndex($database, 'books', 'writer_editor_year'));
            $this->assertNull($this->schemaIndex($database, 'books', '_index_writer'));
            $this->assertNull($this->schemaIndex($database, 'books', '_index_editor'));
        }
    }

    /**
     * @param  Closure(Throwable): Adapter  $adapter
     */
    #[DataProvider('refusingAdapters')]
    public function testAFailedRebuildOnALaterRelatedCollectionLeavesEverythingInPlace(Closure $adapter): void
    {
        $failure = new RuntimeException('the shrunk index could not be created');
        $database = $this->database($adapter($failure));
        $database->createCollection(Collection::create(id: 'shelves', attributes: [Attribute::string(key: 'label', size: 64)], permissions: self::permissions()));
        $database->createRelationship('authors', Relationship::oneToMany(relatedCollection: 'shelves', twoWay: true, key: 'shelves', twoWayKey: 'owner'));
        $database->createRelationship('authors', Relationship::oneToMany(relatedCollection: 'books', twoWay: true, key: 'books', twoWayKey: 'writer'));
        $database->createIndex('shelves', Index::key(key: 'owner_label', attributes: ['owner', 'label']));
        $database->createIndex('books', Index::key(key: 'by_year', attributes: ['year']));
        $database->createIndex('books', Index::unique(key: 'writer_title', attributes: ['writer', 'title']));
        $database->createIndex('books', Index::key(key: self::REFUSED, attributes: ['writer', 'title', 'year']));

        $database->createDocument('authors', new Document([Document::ID => 'first', 'name' => 'First', 'born' => 1900, Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('authors', new Document([Document::ID => 'second', 'name' => 'Second', 'born' => 1901, Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('shelves', new Document([Document::ID => 'top', 'label' => 'Top', 'owner' => 'first', Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('books', new Document([Document::ID => 'one', 'title' => 'Same', 'year' => 2000, 'writer' => 'first', Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('books', new Document([Document::ID => 'two', 'title' => 'Same', 'year' => 2001, 'writer' => 'second', Document::PERMISSIONS => self::permissions()]));

        $collections = ['authors', 'shelves', 'books'];
        $attributes = \array_combine($collections, \array_map(fn (string $collection): array => $this->attributeKeys($database, $collection), $collections));
        $indexes = \array_combine($collections, \array_map(fn (string $collection): array => $this->indexShapes($database, $collection), $collections));
        $schemas = $this->isPhysical($database)
            ? \array_combine($collections, \array_map(fn (string $collection): array => [$this->schemaColumns($database, $collection), $this->schemaIndexShapes($database, $collection)], $collections))
            : [];

        try {
            $database->deleteCollection('authors');
            $this->fail('a shrunk index the engine refuses must fail the delete');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error, 'the adapter failure reaches the caller unchanged, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertNotNull($database->silent(fn () => $database->findCollection('authors')), 'the collection is not deleted');
        foreach ($collections as $collection) {
            $this->assertSame($attributes[$collection], $this->attributeKeys($database, $collection), "{$collection} keeps both relationships");
            $this->assertSame($indexes[$collection], $this->indexShapes($database, $collection), "the {$collection} indexes are unchanged and in order");
            if ($schemas !== []) {
                $this->assertSame($schemas[$collection], [$this->schemaColumns($database, $collection), $this->schemaIndexShapes($database, $collection)], "the {$collection} schema is unchanged");
            }
        }
        $this->assertSame(2, $database->count('authors'), 'no author is deleted');
        $this->assertSame(1, $database->count('shelves', [Query::equal('owner', ['first'])]), 'the shelf keeps its owner');
        $this->assertSame(2, $database->count('books', [Query::isNotNull('writer')]), 'the books keep their writers');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('selfRelationships')]
    public function testDeletingASelfReferencingCollectionDeletesItsIndexesWithoutRebuildingThem(Closure $adapter, Relationship $relationship, string $valued): void
    {
        $database = $this->database($adapter());
        $database->createCollection(Collection::create(id: 'nodes', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'tags', attributes: [Attribute::string(key: 'label', size: 64)], permissions: self::permissions()));
        $database->createRelationship('nodes', $relationship);
        $database->createRelationship('nodes', Relationship::oneToMany(relatedCollection: 'tags', twoWay: true, key: 'tags', twoWayKey: 'node'));
        $database->createIndex('nodes', Index::unique(key: 'link_name', attributes: [$valued, 'name']));
        $database->createIndex('tags', Index::key(key: 'node_label', attributes: ['node', 'label']));

        $database->createDocument('nodes', new Document([Document::ID => 'root', 'name' => 'Root', Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('nodes', new Document([Document::ID => 'middle', 'name' => 'Same', $valued => 'root', Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('nodes', new Document([Document::ID => 'leaf', 'name' => 'Same', $valued => 'middle', Document::PERMISSIONS => self::permissions()]));
        $database->createDocument('tags', new Document([Document::ID => 'tag', 'label' => 'Tag', 'node' => 'leaf', Document::PERMISSIONS => self::permissions()]));

        $database->deleteCollection('nodes');

        $this->assertNull($database->silent(fn () => $database->findCollection('nodes')), 'an index on the deleted collection is deleted, never rebuilt into a duplicate');
        $this->assertNotContains('nodes', $this->collectionIds($database));
        $this->assertSame(['label'], $this->attributeKeys($database, 'tags'));
        $this->assertSame(['node_label'], $this->indexKeys($database, 'tags'));
        $this->assertSame(['label'], $this->index($database, 'tags', 'node_label')?->attributes);
        $this->assertSame(1, $database->count('tags'), 'the related documents are kept');

        if ($this->isPhysical($database)) {
            $this->assertSame(['label'], $this->schemaColumns($database, 'tags'));
            $this->assertSame(['label'], $this->schemaIndex($database, 'tags', 'node_label')?->columns);
            $this->assertNull($this->schemaIndex($database, 'tags', '_index_node'));
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapterCases')]
    public function testAMissingRelatedCollectionDoesNotBlockTheDelete(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::key(key: 'author_title', attributes: ['author', 'title']));
        $database->silent(fn () => $database->deleteDocument(Database::METADATA, 'authors'));

        try {
            $database->deleteCollection('books');
        } catch (NotFoundException $error) {
            $this->fail('missing related collection metadata must not block the delete: '.$error->getMessage());
        }

        $this->assertNull($database->silent(fn () => $database->findCollection('books')), 'the collection is deleted');
        $this->assertNotContains('books', $this->collectionIds($database));
    }

    private static function relationship(RelationshipType $type, bool $twoWay): Relationship
    {
        return match ($type) {
            RelationshipType::OneToOne => Relationship::oneToOne(relatedCollection: 'authors', key: 'author', twoWay: $twoWay, twoWayKey: 'books'),
            RelationshipType::OneToMany => Relationship::oneToMany(relatedCollection: 'authors', key: 'author', twoWay: $twoWay, twoWayKey: 'books'),
            RelationshipType::ManyToOne => Relationship::manyToOne(relatedCollection: 'authors', key: 'author', twoWay: $twoWay, twoWayKey: 'books'),
            RelationshipType::ManyToMany => Relationship::manyToMany(relatedCollection: 'authors', key: 'author', twoWay: $twoWay, twoWayKey: 'books'),
        };
    }

    private function isPhysical(Database $database): bool
    {
        return $database->getAdapter()->supports(Capability::SchemaIntrospection);
    }

    /**
     * @return list<string>
     */
    private function collectionIds(Database $database): array
    {
        $collections = $database->getAuthorization()->skip(fn (): array => $database->listCollections(100));

        return \array_map(static fn (Collection $collection): string => $collection->getId(), $collections);
    }

    /**
     * @return list<string>
     */
    private function schemaColumns(Database $database, string $collection): array
    {
        $columns = \array_map(static fn (SchemaColumn $column): string => $column->name, $database->getSchemaAttributes($collection));

        return \array_values(\array_filter($columns, static fn (string $column): bool => ! \str_starts_with($column, '_')));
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
     * @return array<string, list<string>>
     */
    private function schemaIndexShapes(Database $database, string $collection): array
    {
        $shapes = [];
        foreach ($database->getSchemaIndexes($collection) as $index) {
            $shapes[$index->name] = $index->columns;
        }
        \ksort($shapes);

        return $shapes;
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
     * @return list<array{string, IndexType, list<string>, list<?int>, list<?OrderDirection>}>
     */
    private function indexShapes(Database $database, string $collection): array
    {
        return \array_map(
            static fn (Index $index): array => [$index->key, $index->type, $index->attributes, $index->lengths, $index->orders],
            $database->getCollection($collection)->indexes(),
        );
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
            ->setDatabase('related_collection_delete')
            ->setNamespace('related_collection_delete_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64), Attribute::integer(key: 'year')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64), Attribute::integer(key: 'born')], permissions: self::permissions()));

        return $database;
    }
}
