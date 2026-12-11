<?php

namespace Tests\Unit\Attributes;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

final class RenamePathsTest extends TestCase
{
    public function testRenameAttributeRenames(): void
    {
        $database = $this->database();

        $database->renameAttribute('items', 'name', 'title');

        $this->assertRenamed($database);
    }

    public function testUpdateAttributeWithAKeyRenames(): void
    {
        $database = $this->database();

        $updated = $database->updateAttribute('items', 'name', new Update(key: 'title'));

        $this->assertSame('title', $updated->key);
        $this->assertRenamed($database);
    }

    /**
     * @return array<string, array{Closure(Database, string, string, string): void}>
     */
    public static function renames(): array
    {
        return [
            'renameAttribute' => [static function (Database $database, string $collection, string $old, string $new): void {
                $database->renameAttribute($collection, $old, $new);
            }],
            'updateAttribute' => [static function (Database $database, string $collection, string $old, string $new): void {
                $database->updateAttribute($collection, $old, new Update(key: $new));
            }],
        ];
    }

    /**
     * @param  Closure(Database, string, string, string): void  $rename
     */
    #[DataProvider('renames')]
    public function testARenameFollowsAnIndexNamingTheAttributeInAnotherCase(Closure $rename): void
    {
        $database = $this->database();
        $database->createIndex('items', Index::key('code_name', ['code', 'Name']));

        $rename($database, 'items', 'name', 'title');

        $indexes = $database->getCollection('items')->indexes();
        $this->assertSame(['title', 'code'], $indexes[0]->attributes);
        $this->assertSame(['code', 'title'], $indexes[1]->attributes, 'the index follows the rename whatever the case it names the attribute in');
    }

    /**
     * @param  Closure(Database, string, string, string): void  $rename
     */
    #[DataProvider('renames')]
    public function testARenameKeepsTheUniqueIndexOfADeclaredDottedAttribute(Closure $rename): void
    {
        $database = $this->database();
        $database->createCollection(Collection::create(
            'dotted',
            attributes: [Attribute::string('a.b', 64)],
            indexes: [Index::unique('unique_ab', ['a.b'])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        $rename($database, 'dotted', 'a.b', 'title');

        $this->assertSame(['title'], $database->getCollection('dotted')->indexes()[0]->attributes);

        $database->createDocument('dotted', new Document(['$id' => 'first', 'title' => 'same']));

        $this->expectException(DuplicateException::class);

        $database->createDocument('dotted', new Document(['$id' => 'second', 'title' => 'same']));
    }

    /**
     * @return array<string, array{Closure(Database, string, string, string): void, Attribute}>
     */
    public static function renamesBesideAHead(): array
    {
        $heads = [
            'a string head' => Attribute::string('a', 64),
            'an object head' => Attribute::object('a'),
        ];

        $cases = [];
        foreach (self::renames() as $path => [$rename]) {
            foreach ($heads as $name => $head) {
                $cases[$path.' beside '.$name] = [$rename, $head];
            }
        }

        return $cases;
    }

    /**
     * @param  Closure(Database, string, string, string): void  $rename
     */
    #[DataProvider('renamesBesideAHead')]
    public function testARenameKeepsTheUniqueIndexOfADeclaredDottedAttributeBesideItsHead(Closure $rename, Attribute $head): void
    {
        $database = $this->database();
        $database->createCollection(Collection::create(
            'dotted',
            attributes: [$head, Attribute::string('a.b', 64)],
            indexes: [Index::unique('unique_ab', ['a.b'])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        $rename($database, 'dotted', 'a.b', 'title');

        $this->assertSame(['title'], $database->getCollection('dotted')->indexes()[0]->attributes);

        $database->createDocument('dotted', new Document(['$id' => 'first', 'title' => 'same']));

        $this->expectException(DuplicateException::class);

        $database->createDocument('dotted', new Document(['$id' => 'second', 'title' => 'same']));
    }

    public function testARolledBackRenameRestoresTheIndexedAttributeAsDeclared(): void
    {
        $adapter = new class () extends Memory {
            public function indexedAttributes(string $collection, string $index): mixed
            {
                return $this->data[$this->key($collection)]['indexes'][$index]['attributes'] ?? null;
            }
        };
        $database = $this->database($adapter);
        $database->createCollection(Collection::create(
            'dotted',
            attributes: [Attribute::string('a.b', 64)],
            indexes: [Index::unique('unique_ab', ['a.b'])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        $adapter->startTransaction();
        $adapter->renameAttribute('dotted', 'a.b', 'title');
        $this->assertSame(['title'], $adapter->indexedAttributes('dotted', 'unique_ab'));
        $adapter->rollbackTransaction();

        $this->assertSame(['a.b'], $adapter->indexedAttributes('dotted', 'unique_ab'), 'the rollback restores the attribute as the index declared it');
    }

    /**
     * @param  Closure(Database, string, string, string): void  $rename
     */
    #[DataProvider('renames')]
    public function testARenameLeavesAnIndexOnAnObjectPathThatFiltersTheSame(Closure $rename): void
    {
        $database = $this->database();
        $database->createCollection(Collection::create(
            'notes',
            attributes: [Attribute::object('meta'), Attribute::string('metacolour', 64)],
            indexes: [Index::unique('unique_colour', ['meta.colour'])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        $rename($database, 'notes', 'metacolour', 'tint');

        $this->assertSame(['meta.colour'], $database->getCollection('notes')->indexes()[0]->attributes);

        $database->createDocument('notes', new Document(['$id' => 'first', 'meta' => ['colour' => 'red'], 'tint' => 'blue']));

        $this->expectException(DuplicateException::class);

        $database->createDocument('notes', new Document(['$id' => 'second', 'meta' => ['colour' => 'red'], 'tint' => 'green']));
    }

    public function testRenameAttributeRefusesAKeyInUse(): void
    {
        $database = $this->database();

        $this->expectException(DuplicateException::class);

        $database->renameAttribute('items', 'name', 'code');
    }

    public function testUpdateAttributeRefusesAKeyInUse(): void
    {
        $database = $this->database();

        $this->expectException(DuplicateException::class);

        $database->updateAttribute('items', 'name', new Update(key: 'code'));
    }

    public function testThereIsNoOtherPublicRenamePath(): void
    {
        $database = $this->database();

        foreach (['updateAttributeMeta', 'updateAttributeRequired', 'updateAttributeFormat', 'updateAttributeFormatOptions', 'updateAttributeFilters', 'updateAttributeDefault'] as $method) {
            $this->assertFalse(\is_callable([$database, $method]), $method.' must not be callable');
        }
    }

    private function assertRenamed(Database $database): void
    {
        $collection = $database->getCollection('items');
        $keys = \array_map(static fn (Attribute $attribute): string => $attribute->key, $collection->attributes());

        $this->assertSame(['title', 'code'], $keys);
        $this->assertSame(['title', 'code'], $collection->indexes()[0]->attributes);

        $document = $database->getDocument('items', 'first');
        $this->assertSame('First', $document->getAttribute('title'));
        $this->assertFalse($document->offsetExists('name'));
    }

    private function database(Memory $adapter = new Memory()): Database
    {
        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setAuthorization(new Authorization())
            ->setDatabase('rename_paths')
            ->setNamespace('rename_paths_'.\uniqid());
        $database->create();
        $database->createCollection(Collection::create(
            'items',
            attributes: [Attribute::string('name', 64), Attribute::string('code', 16)],
            indexes: [Index::key('name_code', ['name', 'code'])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $database->createDocument('items', new Document([
            '$id' => 'first',
            '$permissions' => [Permission::read(Role::any())],
            'name' => 'First',
            'code' => 'f',
        ]));

        return $database;
    }
}
