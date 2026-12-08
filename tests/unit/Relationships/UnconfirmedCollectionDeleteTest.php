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
use Utopia\Database\Exception\Unconfirmed as UnconfirmedException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipSide;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

final class UnconfirmedCollectionDeleteTest extends TestCase
{
    /**
     * @return array<string, array{Closure(Throwable): Adapter}>
     */
    public static function unconfirmingAdapters(): array
    {
        return [
            'memory' => [static fn (Throwable $failure): Adapter => new class ($failure) extends Memory {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct();
                }

                #[\Override]
                public function deleteRelationship(string $collection, Relationship $relationship, RelationshipSide $side): bool
                {
                    parent::deleteRelationship($collection, $relationship, $side);

                    throw $this->failure;
                }
            }],
            'sqlite' => [static fn (Throwable $failure): Adapter => new class ($failure) extends SQLite {
                public function __construct(private readonly Throwable $failure)
                {
                    parent::__construct(new PDO('sqlite::memory:'));
                }

                #[\Override]
                public function deleteRelationship(string $collection, Relationship $relationship, RelationshipSide $side): bool
                {
                    parent::deleteRelationship($collection, $relationship, $side);

                    throw $this->failure;
                }
            }],
        ];
    }

    /**
     * @param  Closure(Throwable): Adapter  $adapter
     */
    #[DataProvider('unconfirmingAdapters')]
    public function testAnUnconfirmedFirstDropIsRethrownWithoutRestoringTheIndexes(Closure $adapter): void
    {
        $failure = new UnconfirmedException('the relationship drop could not be confirmed');
        $database = $this->database($adapter($failure));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', twoWay: true, key: 'author', twoWayKey: 'books'));
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('books', Index::key(key: 'by_year', attributes: ['year']));

        try {
            $database->deleteCollection('authors');
            $this->fail('an unconfirmed relationship drop must fail the delete');
        } catch (Throwable $error) {
            $this->assertSame($failure, $error, 'the unconfirmed drop reaches the caller unchanged, got '.$error::class.': '.$error->getMessage());
        }

        $this->assertSame(['title_author', 'by_year'], $this->indexKeys($database, 'books'), 'the relationship index stays deleted');
        $this->assertSame(['title'], $this->index($database, 'books', 'title_author')?->attributes, 'the shrunk index is kept, as the drop may have committed');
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
            ->setDatabase('unconfirmed_collection_delete')
            ->setNamespace('unconfirmed_collection_delete_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(id: 'books', attributes: [Attribute::string(key: 'title', size: 64), Attribute::integer(key: 'year')], permissions: self::permissions()));
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64), Attribute::integer(key: 'born')], permissions: self::permissions()));

        return $database;
    }
}
