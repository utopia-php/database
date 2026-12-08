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
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Relationship\Update;
use Utopia\Database\Role;
use Utopia\Database\Schema\Column as SchemaColumn;
use Utopia\Database\Schema\Index as SchemaIndex;
use Utopia\Database\Validator\Authorization;

final class SelfRelationshipTest extends TestCase
{
    private const string COLLECTION = 'nodes';

    private const array OTHER_ATTRIBUTES = ['name', 'rank'];

    /**
     * @return array<string, array{Closure(): Adapter, Relationship, array<string, string>, list<string>}>
     */
    public static function relationships(): array
    {
        $adapters = [
            'memory' => static fn (): Adapter => new Memory(),
            'sqlite' => static fn (): Adapter => new SQLite(new PDO('sqlite::memory:')),
        ];

        $relationships = [
            'one to one' => [
                Relationship::oneToOne(relatedCollection: self::COLLECTION, twoWay: true, key: 'next', twoWayKey: 'previous'),
                ['next' => 'successor', 'previous' => 'predecessor'],
                ['next', 'previous'],
            ],
            'one to many' => [
                Relationship::oneToMany(relatedCollection: self::COLLECTION, twoWay: true, key: 'children', twoWayKey: 'parent'),
                ['children' => 'offspring', 'parent' => 'ancestor'],
                ['parent'],
            ],
            'many to one' => [
                Relationship::manyToOne(relatedCollection: self::COLLECTION, twoWay: true, key: 'parent', twoWayKey: 'children'),
                ['parent' => 'ancestor', 'children' => 'offspring'],
                ['parent'],
            ],
        ];

        $cases = [];
        foreach ($adapters as $adapterName => $adapter) {
            foreach ($relationships as $relationshipName => [$relationship, $renames, $valued]) {
                $cases["{$adapterName} {$relationshipName}"] = [$adapter, $relationship, $renames, $valued];
            }
        }

        return $cases;
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  array<string, string>  $renames
     * @param  list<string>  $valued
     */
    #[DataProvider('relationships')]
    public function testCreatingStoresBothSidesOnTheCollection(Closure $adapter, Relationship $relationship, array $renames, array $valued): void
    {
        $database = $this->database($adapter());

        $database->createRelationship(self::COLLECTION, $relationship);

        $this->assertSame([...self::OTHER_ATTRIBUTES, ...\array_keys($renames)], $this->attributeKeys($database));
        foreach ($valued as $key) {
            $this->assertSame([$key], $this->index($database, '_index_'.$key)?->attributes, "the relationship index on {$key} is stored");
        }

        $this->createUserIndexes($database, $valued);

        if ($this->isPhysical($database)) {
            $this->assertSame([...self::OTHER_ATTRIBUTES, ...$valued], $this->schemaColumns($database));
            foreach ($valued as $key) {
                $this->assertSame([$key], $this->schemaIndex($database, '_index_'.$key)?->columns);
            }
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  array<string, string>  $renames
     * @param  list<string>  $valued
     */
    #[DataProvider('relationships')]
    public function testRenamingBothKeysRenamesThemInTheIndexes(Closure $adapter, Relationship $relationship, array $renames, array $valued): void
    {
        $database = $this->database($adapter());
        $database->createRelationship(self::COLLECTION, $relationship);
        $this->createUserIndexes($database, $valued);

        [$newKey, $newTwoWayKey] = \array_values($renames);
        $database->updateRelationship(self::COLLECTION, $relationship->key ?? '', new Update(key: $newKey, twoWayKey: $newTwoWayKey));

        $this->assertSame([...self::OTHER_ATTRIBUTES, ...\array_values($renames)], $this->attributeKeys($database));
        foreach ($valued as $position => $key) {
            $renamed = $renames[$key];
            $this->assertSame([$renamed, self::OTHER_ATTRIBUTES[$position]], $this->index($database, 'by_'.$key)?->attributes, "the user index on {$key} follows its rename");
            $this->assertNull($this->index($database, '_index_'.$key));
            $this->assertSame([$renamed], $this->index($database, '_index_'.$renamed)?->attributes, "the relationship index on {$key} follows its rename");

            if ($this->isPhysical($database)) {
                $this->assertSame([$renamed, self::OTHER_ATTRIBUTES[$position]], $this->schemaIndex($database, 'by_'.$key)?->columns);
                $this->assertSame([$renamed], $this->schemaIndex($database, '_index_'.$renamed)?->columns);
            }
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  array<string, string>  $renames
     * @param  list<string>  $valued
     */
    #[DataProvider('relationships')]
    public function testDeletingPrunesBothKeysFromTheIndexes(Closure $adapter, Relationship $relationship, array $renames, array $valued): void
    {
        $database = $this->database($adapter());
        $database->createRelationship(self::COLLECTION, $relationship);
        $this->createUserIndexes($database, $valued);

        $database->deleteRelationship(self::COLLECTION, $relationship->key ?? '');

        $this->assertSame(self::OTHER_ATTRIBUTES, $this->attributeKeys($database));
        $this->assertSame(\array_map(static fn (string $key): string => 'by_'.$key, $valued), $this->indexKeys($database), 'the relationship indexes are deleted and the user indexes kept');
        foreach ($valued as $position => $key) {
            $this->assertSame([self::OTHER_ATTRIBUTES[$position]], $this->index($database, 'by_'.$key)?->attributes, "the user index on {$key} is pruned");
        }

        if ($this->isPhysical($database)) {
            $this->assertSame(self::OTHER_ATTRIBUTES, $this->schemaColumns($database));
            foreach ($valued as $position => $key) {
                $this->assertSame([self::OTHER_ATTRIBUTES[$position]], $this->schemaIndex($database, 'by_'.$key)?->columns);
                $this->assertNull($this->schemaIndex($database, '_index_'.$key));
            }
        }
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  array<string, string>  $renames
     * @param  list<string>  $valued
     */
    #[DataProvider('relationships')]
    public function testDeletingTheCollectionDropsBothSides(Closure $adapter, Relationship $relationship, array $renames, array $valued): void
    {
        $database = $this->database($adapter());
        $database->createRelationship(self::COLLECTION, $relationship);
        $this->createUserIndexes($database, $valued);

        $database->deleteCollection(self::COLLECTION);

        $this->assertNull($database->silent(fn () => $database->findCollection(self::COLLECTION)));
    }

    /**
     * @param  Closure(): Adapter  $adapter
     * @param  array<string, string>  $renames
     * @param  list<string>  $valued
     */
    #[DataProvider('relationships')]
    public function testOneKeyForBothSidesIsRefused(Closure $adapter, Relationship $relationship, array $renames, array $valued): void
    {
        $database = $this->database($adapter());

        $this->assertDuplicateRefused(fn () => $database->createRelationship(self::COLLECTION, $relationship->apply(new Update(key: 'link', twoWayKey: 'link'))));
        $this->assertDuplicateRefused(fn () => $database->createRelationship(self::COLLECTION, Relationship::manyToOne(relatedCollection: self::COLLECTION)));
        $this->assertSame(self::OTHER_ATTRIBUTES, $this->attributeKeys($database), 'a refused relationship stores no attribute');

        $database->createRelationship(self::COLLECTION, $relationship);
        $this->assertDuplicateRefused(fn () => $database->updateRelationship(self::COLLECTION, $relationship->key ?? '', new Update(key: 'link', twoWayKey: 'link')));
        $this->assertSame([...self::OTHER_ATTRIBUTES, ...\array_keys($renames)], $this->attributeKeys($database), 'a refused rename changes no attribute');
    }

    /**
     * @param  list<string>  $valued
     */
    private function createUserIndexes(Database $database, array $valued): void
    {
        foreach ($valued as $position => $key) {
            $database->createIndex(self::COLLECTION, Index::key(key: 'by_'.$key, attributes: [$key, self::OTHER_ATTRIBUTES[$position]]));
        }
    }

    private function assertDuplicateRefused(Closure $change): void
    {
        try {
            $change();
            $this->fail('one key for both sides of a relationship on one collection must be refused');
        } catch (Throwable $error) {
            $this->assertInstanceOf(DuplicateException::class, $error, 'the refusal is a duplicate, got '.$error::class.': '.$error->getMessage());
        }
    }

    private function isPhysical(Database $database): bool
    {
        return $database->getAdapter()->supports(Capability::SchemaIntrospection);
    }

    /**
     * @return list<string>
     */
    private function schemaColumns(Database $database): array
    {
        $columns = \array_map(static fn (SchemaColumn $column): string => $column->name, $database->getSchemaAttributes(self::COLLECTION));

        return \array_values(\array_filter($columns, static fn (string $column): bool => ! \str_starts_with($column, '_')));
    }

    private function schemaIndex(Database $database, string $key): ?SchemaIndex
    {
        foreach ($database->getSchemaIndexes(self::COLLECTION) as $index) {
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
        return \array_map(static fn (Attribute $attribute): string => $attribute->key, $database->getCollection(self::COLLECTION)->attributes());
    }

    private function index(Database $database, string $key): ?Index
    {
        foreach ($database->getCollection(self::COLLECTION)->indexes() as $index) {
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
        return \array_map(static fn (Index $index): string => $index->key, $database->getCollection(self::COLLECTION)->indexes());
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
            ->setDatabase('self_relationship')
            ->setNamespace('self_relationship_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());

        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: [Attribute::string(key: 'name', size: 64), Attribute::integer(key: 'rank')],
            permissions: self::permissions(),
        ));

        return $database;
    }
}
