<?php

namespace Tests\Unit;

use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Role;

final class FilterCollectionTest extends TestCase
{
    private const string COLLECTION = 'resources';

    private const string FILTER = 'recordCollection';

    /**
     * @var array<int, string>
     */
    private static array $seen = [];

    /**
     * @return array<string, array{\Closure(): Adapter}>
     */
    public static function adapters(): array
    {
        return [
            'memory' => [static fn (): Adapter => new Memory()],
            'sqlite' => [static fn (): Adapter => new SQLite(new PDO('sqlite::memory:'))],
        ];
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testDecodeFilterSeesTheCollectionOnEveryRead(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'name' => 'one', 'derived' => '']));

        self::$seen = [];
        $database->getDocument(self::COLLECTION, 'one');
        $this->assertSame([self::COLLECTION], self::$seen, 'getDocument() decoded without the collection');

        self::$seen = [];
        $found = $database->find(self::COLLECTION);
        $this->assertSame([self::COLLECTION], self::$seen, 'find() decoded without the collection');
        $this->assertSame(self::COLLECTION, $found[0]->getCollection());

        self::$seen = [];
        $selected = $database->find(self::COLLECTION, [Query::select(['name'])]);
        $this->assertSame(self::COLLECTION, $selected[0]->getCollection(), 'find() with a selection lost the collection');
    }

    /**
     * @param  \Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testFindKeepsTheCollectionAsTheLastKey(\Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->addHook(new Relationships());
        $database->createCollection(Collection::create(
            id: 'owners',
            attributes: [Attribute::string(key: 'name', size: 64)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $database->createRelationship(self::COLLECTION, Relationship::manyToOne(relatedCollection: 'owners', key: 'owner'));
        $database->createDocument('owners', new Document([Document::ID => 'ann', 'name' => 'Ann']));
        $database->createDocument(self::COLLECTION, new Document([Document::ID => 'one', 'name' => 'one', 'derived' => '', 'owner' => 'ann']));

        $found = $database->find(self::COLLECTION);

        $owner = $found[0]->getAttribute('owner');
        $this->assertInstanceOf(Document::class, $owner);
        $this->assertSame('ann', $owner->getId());
        $this->assertSame(Document::COLLECTION, \array_key_last($found[0]->getArrayCopy()));
    }

    private function database(Adapter $adapter): Database
    {
        Database::addFilter(
            self::FILTER,
            static fn (mixed $value): mixed => $value,
            static function (mixed $value, Document $document): mixed {
                self::$seen[] = $document->getCollection();

                return $value;
            },
        );

        $database = new Database($adapter, new Cache(new None()));
        $database->setDatabase('filters')->setNamespace('collection_'.\uniqid());
        $database->create();
        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: [
                Attribute::string(key: 'name', size: 64),
                Attribute::string(key: 'derived', size: 64, filters: [self::FILTER]),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        return $database;
    }
}
