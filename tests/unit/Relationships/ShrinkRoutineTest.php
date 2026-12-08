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
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\Role;
use Utopia\Database\Schema\Column;
use Utopia\Database\Validator\Authorization;

final class ShrinkRoutineTest extends TestCase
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
     * @return array<string, array{Closure(string): Adapter}>
     */
    public static function refusingAdapters(): array
    {
        return [
            'memory' => [self::refusingMemory(...)],
            'sqlite' => [self::refusingSQLite(...)],
        ];
    }

    /**
     * @return array<string, array{Closure(): Adapter, string, string, Update}>
     */
    public static function flips(): array
    {
        $flips = [];
        foreach (self::adapters() as $name => [$adapter]) {
            $flips[$name.' from the parent renaming the child key'] = [$adapter, 'books', 'author', new Update(twoWayKey: 'novel', twoWay: false)];
            $flips[$name.' from the child renaming its own key'] = [$adapter, 'authors', 'book', new Update(key: 'novel', twoWay: false)];
        }

        return $flips;
    }

    public function testAnAttributeDeleteFailsWhenTheEngineHoldsTheRebuiltIndexAlready(): void
    {
        $database = $this->database(self::refusingMemory('title_year'));
        $database->createAttribute('books', Attribute::integer(key: 'pages'));
        $database->createIndex('books', Index::key(key: 'pages_index', attributes: ['pages']));
        $database->createIndex('books', Index::key(key: 'title_year', attributes: ['title', 'year'], lengths: [32, null]));
        $database->createIndex('books', Index::key(key: 'year_index', attributes: ['year']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'year' => 1843, 'pages' => 12]));
        $indexes = $this->indexDefinitions($database, 'books');

        try {
            $database->deleteAttribute('books', 'year');
            $this->fail('a rebuilt index the engine already holds under another name must not be adopted');
        } catch (Throwable $error) {
            $this->assertInstanceOf(DuplicateException::class, $error, 'the engine duplicate fails the delete, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertContains('year', $this->attributeKeys($database, 'books'), 'the attribute is kept');
        $this->assertSame($indexes, $this->indexDefinitions($database, 'books'), 'every index is back as it was, in its place');
        $this->assertSame(1843, $database->getDocument('books', 'notes')->getAttribute('year'), 'the column and its data are kept');
    }

    public function testARelationshipDeleteFailsWhenTheEngineHoldsTheRebuiltIndexAlready(): void
    {
        $database = $this->database(self::refusingMemory('title_author'));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $indexes = $this->indexDefinitions($database, 'books');

        try {
            $database->deleteRelationship('books', 'author');
            $this->fail('a rebuilt index the engine already holds under another name must not be adopted');
        } catch (Throwable $error) {
            $this->assertInstanceOf(DuplicateException::class, $error, 'the engine duplicate fails the delete, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertContains('author', $this->attributeKeys($database, 'books'), 'the relationship is kept');
        $this->assertContains('books', $this->attributeKeys($database, 'authors'), 'its inverse is kept');
        $this->assertSame($indexes, $this->indexDefinitions($database, 'books'), 'every index is back as it was, in its place');
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('flips')]
    public function testAOneWayFlipWithARenameShrinksTheChildIndexes(Closure $adapter, string $collection, string $key, Update $update): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'name_book', attributes: ['name', 'book'], lengths: [32, null]));
        $database->createIndex('authors', Index::key(key: 'born', attributes: ['born']));

        $database->updateRelationship($collection, $key, $update);

        $child = $this->attribute($database, 'authors', 'novel');
        $this->assertNotNull($child, 'the child key is renamed');
        $this->assertFalse($child->relationship?->twoWay);

        $this->assertSame(['name_book', 'born'], $this->indexKeys($database, 'authors'), 'the unique index of the child key is deleted');
        $shrunk = $this->index($database, 'authors', 'name_book');
        $this->assertSame(['name'], $shrunk?->attributes, 'the child key leaves the index in its place');
        $this->assertSame([32], $shrunk->lengths);
        $this->assertSame(['author'], $this->index($database, 'books', '_index_author')?->attributes, 'the parent keeps its unique index');

        if ($database->getAdapter() instanceof SQLite) {
            $schema = [];
            foreach ($database->getSchemaIndexes('authors') as $index) {
                $schema[$index->name] = $index->columns;
            }
            $this->assertArrayNotHasKey('_index_book', $schema, 'the engine drops the unique index of the child key');
            $this->assertSame(['name'], $schema['name_book'] ?? null, 'the engine holds the shrunk index');
        }
    }

    /**
     * @param  Closure(string): Adapter  $adapter
     */
    #[DataProvider('refusingAdapters')]
    public function testAOneWayFlipWithARenameWhoseShrunkIndexTheEngineRefusesChangesNothing(Closure $adapter): void
    {
        $database = $this->database($adapter('name_book'));
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::unique(key: 'born_book', attributes: ['born', 'book']));
        $database->createIndex('authors', Index::key(key: 'name_book', attributes: ['name', 'book'], lengths: [32, null]));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes']));
        $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Letters']));
        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada', 'book' => 'notes']));
        $database->createDocument('authors', new Document([Document::ID => 'lovelace', 'name' => 'Ada', 'book' => 'letters']));
        $books = $this->indexDefinitions($database, 'books');
        $authors = $this->indexDefinitions($database, 'authors');

        try {
            $database->updateRelationship('books', 'author', new Update(key: 'writer', twoWayKey: 'novel', twoWay: false));
            $this->fail('a flip whose shrunk index the engine refuses must fail');
        } catch (Throwable $error) {
            $this->assertInstanceOf(DuplicateException::class, $error, 'the engine refusal fails the flip, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertTrue($this->attribute($database, 'books', 'author')?->relationship?->twoWay, 'the parent keeps its key and stays two-way');
        $this->assertTrue($this->attribute($database, 'authors', 'book')?->relationship?->twoWay, 'the child keeps its key and stays two-way');
        $this->assertSame($books, $this->indexDefinitions($database, 'books'));
        $this->assertSame($authors, $this->indexDefinitions($database, 'authors'), 'every child index is back as it was, in its place');

        if ($database->getAdapter() instanceof SQLite) {
            $columns = \array_map(static fn (Column $column): string => $column->name, $database->getSchemaAttributes('books'));
            $this->assertContains('author', $columns, 'the engine renames the parent column back');
            $this->assertNotContains('writer', $columns);
            $schema = [];
            foreach ($database->getSchemaIndexes('authors') as $index) {
                $schema[$index->name] = $index->columns;
            }
            $this->assertSame(['born', 'book'], $schema['born_book'] ?? null, 'the engine holds the dropped unique index again');
            $this->assertSame(['name', 'book'], $schema['name_book'] ?? null, 'the engine holds the original index again');
        }

        $book = $database->getDocument('authors', 'ada')->getAttribute('book');
        $this->assertInstanceOf(Document::class, $book, 'the data is kept');
        $this->assertSame('notes', $book->getId());
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testACollectionWhoseRelatedCollectionIsGoneIsDeleted(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $this->forget($database, 'authors');

        $database->deleteCollection('books');

        $this->assertNull($database->silent(fn () => $database->findCollection('books')));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAManyToManyWhoseRelatedCollectionIsGoneRefusesTheDeleteBeforeChangingAnything(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createRelationship('books', Relationship::manyToMany(relatedCollection: 'shelves', key: 'shelves'));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $authors = $this->indexDefinitions($database, 'authors');
        $books = $this->indexDefinitions($database, 'books');
        $this->forget($database, 'shelves');

        try {
            $database->deleteCollection('books');
            $this->fail('the junction of a many-to-many cannot be found without its related collection');
        } catch (NotFoundException $error) {
            $this->assertSame('Collection not found', $error->getMessage());
        }

        $this->assertSame($books, $this->indexDefinitions($database, 'books'));
        $this->assertSame($authors, $this->indexDefinitions($database, 'authors'));
        $this->assertContains('author', $this->attributeKeys($database, 'books'));
    }

    private function forget(Database $database, string $collection): void
    {
        $database->getAdapter()->deleteCollection($collection);
        $database->silent(fn (): bool => $database->deleteDocument(Database::METADATA, $collection));
        $database->purgeCachedCollection($collection);
    }

    private static function refusingMemory(string $key): Memory
    {
        return new class ($key) extends Memory {
            public function __construct(private readonly string $refused)
            {
                parent::__construct();
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
            {
                if ($index->key === $this->refused && \count($index->attributes) === 1) {
                    throw new DuplicateException('An equivalent index already exists');
                }

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
            }
        };
    }

    private static function refusingSQLite(string $key): SQLite
    {
        return new class ($key) extends SQLite {
            public function __construct(private readonly string $refused)
            {
                parent::__construct(new PDO('sqlite::memory:'));
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = [], Event $event = Event::IndexCreate): bool
            {
                if ($index->key === $this->refused && \count($index->attributes) === 1) {
                    throw new DuplicateException('An equivalent index already exists');
                }

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation, $event);
            }
        };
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
    private function attributeKeys(Database $database, string $collection): array
    {
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection($collection)->attributes());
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
            ->setDatabase('shrink_routine')
            ->setNamespace('shrink_routine_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64), Attribute::integer(key: 'year')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64), Attribute::integer(key: 'born')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'shelves', attributes: [Attribute::string(key: 'label', size: 64)], permissions: self::permissions()));

        return $database;
    }
}
