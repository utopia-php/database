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
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\Schema\IndexType;

final class RelationshipIndexIdentityTest extends TestCase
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
    public function testAPrunedUniqueIndexOnTheAttributesOfARelationshipKeyIndexIsRebuilt(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'authors', key: 'author'));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'shelves', key: 'shelf'));
        $database->createIndex('books', Index::unique(key: 'author_shelf', attributes: ['author', 'shelf']));
        $this->assertSame(IndexType::Key, $this->index($database, 'books', '_index_author')?->type);

        $database->deleteRelationship('books', 'shelf');

        $rebuilt = $this->index($database, 'books', 'author_shelf');
        $this->assertNotNull($rebuilt, 'a pruned unique index is not identical to the key index of a relationship');
        $this->assertSame(IndexType::Unique, $rebuilt->type);
        $this->assertSame(['author'], $rebuilt->attributes);

        if ($this->isPhysical($database)) {
            $this->assertSame(['author'], $this->schemaIndex($database, 'books', 'author_shelf')?->columns);
        }

        $database->createDocument('authors', new Document([Document::ID => 'ada', 'name' => 'Ada']));
        $database->createDocument('books', new Document([Document::ID => 'notes', 'title' => 'Notes', 'author' => 'ada']));
        $this->assertDuplicateRefused(fn () => $database->createDocument('books', new Document([Document::ID => 'letters', 'title' => 'Letters', 'author' => 'ada'])));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('adapters')]
    public function testAPrunedIndexIsNotComparedWithTheUniqueIndexOfARelationship(Closure $adapter): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', Relationship::oneToOne(relatedCollection: 'authors', key: 'author'));
        $database->createRelationship('books', Relationship::manyToOne(relatedCollection: 'shelves', key: 'shelf'));
        $database->createIndex('books', Index::unique(key: 'author_shelf', attributes: ['author', 'shelf']));
        $this->assertSame(IndexType::Unique, $this->index($database, 'books', '_index_author')?->type);

        $database->deleteRelationship('books', 'shelf');

        $rebuilt = $this->index($database, 'books', 'author_shelf');
        $this->assertNotNull($rebuilt, 'the index of a relationship is not one a pruned index can duplicate');
        $this->assertSame(IndexType::Unique, $rebuilt->type);
        $this->assertSame(['author'], $rebuilt->attributes);
        $this->assertSame(['author'], $this->index($database, 'books', '_index_author')?->attributes);

        $database->deleteRelationship('books', 'author');

        $this->assertNull($this->index($database, 'books', '_index_author'));
        $this->assertNull($this->index($database, 'books', 'author_shelf'), 'an index left on no attribute is still deleted');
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
