<?php

namespace Tests\Unit\Relationships;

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
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\Schema\Column as SchemaColumn;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Validator\Authorization;

final class RelatedCollectionDeleteTest extends TestCase
{
    /**
     * @return array<string, array{Closure(): Adapter, Relationship}>
     */
    public static function oneWayRelationships(): array
    {
        $adapters = [
            'memory' => static fn (): Adapter => new Memory(),
            'sqlite' => static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')),
        ];

        $relationships = [
            'many to one' => Relationship::manyToOne(relatedCollection: 'authors', key: 'author'),
            'one to one' => Relationship::oneToOne(relatedCollection: 'authors', key: 'author'),
        ];

        $cases = [];
        foreach ($adapters as $adapterName => $adapter) {
            foreach ($relationships as $relationshipName => $relationship) {
                $cases["{$adapterName} {$relationshipName}"] = [$adapter, $relationship];
            }
        }

        return $cases;
    }

    /**
     * @param  Closure(): Adapter  $adapter
     */
    #[DataProvider('oneWayRelationships')]
    public function testDeletingTheRelatedCollectionDropsTheKeyFromTheParent(Closure $adapter, Relationship $relationship): void
    {
        $database = $this->database($adapter());
        $database->createRelationship('books', $relationship);
        $database->createIndex('books', Index::key(key: 'title_author', attributes: ['title', 'author']));
        $database->createIndex('books', Index::unique(key: 'author_year', attributes: ['author', 'year']));

        $database->deleteCollection('authors');

        $this->assertNull($database->silent(fn () => $database->findCollection('authors')));
        $this->assertSame(['title', 'year'], $this->attributeKeys($database));
        $this->assertSame(['title_author', 'author_year'], $this->indexKeys($database), 'the relationship index is deleted and the user indexes kept');
        $this->assertSame(['title'], $this->index($database, 'title_author')?->attributes);
        $this->assertSame(['year'], $this->index($database, 'author_year')?->attributes);

        if ($database->getAdapter()->supports(Capability::SchemaIntrospection)) {
            $columns = \array_map(static fn (SchemaColumn $column): string => $column->name, $database->getSchemaAttributes('books'));
            $this->assertNotContains('author', $columns, 'the relationship column is dropped from the parent');
            $this->assertNull($this->schemaIndex($database, '_index_author'));
            $this->assertSame(['title'], $this->schemaIndex($database, 'title_author')?->columns);
            $this->assertSame(['year'], $this->schemaIndex($database, 'author_year')?->columns);
        }
    }

    private function schemaIndex(Database $database, string $key): ?SchemaIndex
    {
        foreach ($database->getSchemaIndexes('books') as $index) {
            if ($index->name === $key) {
                return $index;
            }
        }

        return null;
    }

    /**
     * @return list<string>
     */
    private function attributeKeys(Database $database): array
    {
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection('books')->attributes());
    }

    private function index(Database $database, string $key): ?Index
    {
        foreach ($database->getCollection('books')->indexes() as $index) {
            if ($index->key === $key) {
                return $index;
            }
        }

        return null;
    }

    /**
     * @return list<string>
     */
    private function indexKeys(Database $database): array
    {
        return \array_map(static fn (Index $index): string => $index->key, $database->getCollection('books')->indexes());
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
        $database->createCollection(Collection::create(id: 'authors', attributes: [Attribute::string(key: 'name', size: 64)], permissions: self::permissions()));

        return $database;
    }
}
