<?php

namespace Tests\Unit\Indexes;

use Closure;
use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Unit\Event\RecordingLifecycle;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Event;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

final class ShrinkEventsTest extends TestCase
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
    public function testAnAttributeDeleteShrinksWithoutIndexEvents(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createIndex('books', Index::key(key: 'title_year', attributes: ['title', 'year'], lengths: [32, null]));
        $database->createIndex('books', Index::unique(key: 'by_year', attributes: ['year']));
        $recorder = $this->record($database);

        $database->deleteAttribute('books', 'year');

        $this->assertSame(['title_year'], $this->indexKeys($database, 'books'), 'the unique index is deleted');
        $this->assertSame(['title'], $this->index($database, 'books', 'title_year')?->attributes, 'the key index is shrunk');
        $this->assertSilent($recorder, Event::AttributeDelete);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testARelationshipDeleteShrinksWithoutIndexEvents(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('books', Index::unique(key: 'author_year', attributes: ['author', 'year']));
        $recorder = $this->record($database);

        $database->deleteRelationship('books', 'author');

        $this->assertSame(['title_author'], $this->indexKeys($database, 'books'), 'the relationship and unique indexes are deleted');
        $this->assertSame(['title'], $this->index($database, 'books', 'title_author')?->attributes, 'the key index is shrunk');
        $this->assertSilent($recorder, Event::AttributeDelete);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAOneWayFlipShrinksWithoutIndexEvents(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'book'));
        $database->createIndex('authors', Index::key(key: 'name_book', attributes: ['name', 'book'], lengths: [32, null]));
        $database->createIndex('authors', Index::unique(key: 'born_book', attributes: ['born', 'book']));
        $recorder = $this->record($database);

        $database->updateRelationship('books', 'author', new Update(twoWay: false));

        $this->assertSame(['_index_book', 'name_book'], $this->indexKeys($database, 'authors'), 'the user unique index of the child key is deleted, the relationship index kept');
        $this->assertSame(['name'], $this->index($database, 'authors', 'name_book')?->attributes, 'the key index is shrunk');
        $this->assertSilent($recorder, Event::AttributeUpdate);
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testACollectionDeleteShrinksTheRelatedCollectionWithoutIndexEvents(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('books', Index::unique(key: 'author_year', attributes: ['author', 'year']));
        $recorder = $this->record($database);

        $database->deleteCollection('authors');

        $this->assertNull($database->silent(fn () => $database->findCollection('authors')), 'the collection is deleted');
        $this->assertSame(['title_author'], $this->indexKeys($database, 'books'), 'the relationship and unique indexes are deleted');
        $this->assertSame(['title'], $this->index($database, 'books', 'title_author')?->attributes, 'the key index is shrunk');
        $this->assertSilent($recorder, Event::CollectionDelete);
    }

    private function assertSilent(RecordingLifecycle $recorder, Event $heard): void
    {
        $this->assertNotSame([], $recorder->received($heard), 'the listener hears the operation itself');
        $this->assertSame([], $recorder->received(Event::IndexDelete), 'the shrink dispatched an index_delete');
        $this->assertSame([], $recorder->received(Event::IndexCreate), 'the shrink dispatched an index_create');
    }

    private function record(Database $database): RecordingLifecycle
    {
        $recorder = new RecordingLifecycle();
        $database->addHook($recorder);

        return $recorder;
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
            ->setDatabase('shrink_events')
            ->setNamespace('shrink_events_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64), Attribute::integer(key: 'year')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64), Attribute::integer(key: 'born')], permissions: self::permissions()));

        return $database;
    }
}
