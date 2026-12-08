<?php

namespace Tests\Unit\Indexes;

use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Unique as UniqueException;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;

final class IndexedAttributeRenameTest extends TestCase
{
    private const string PEOPLE = 'people';

    public function testWithAttributesReplacesOnlyTheAttributes(): void
    {
        $index = Index::unique(key: 'by_city', attributes: ['city', 'name'], lengths: [32, null], orders: [OrderDirection::Desc, null]);

        $renamed = $index->withAttributes(['town', 'name']);

        $this->assertSame(['town', 'name'], $renamed->attributes);
        $this->assertSame('by_city', $renamed->key);
        $this->assertSame($index->type, $renamed->type);
        $this->assertSame([32, null], $renamed->lengths);
        $this->assertSame([OrderDirection::Desc, null], $renamed->orders);
        $this->assertSame(['city', 'name'], $index->attributes, 'The index it was made from must be left as it was');
    }

    public function testRenamingAnObjectAttributeRenamesTheIndexPathsUnderIt(): void
    {
        $database = $this->database();

        $database->renameAttribute(self::PEOPLE, 'profile', 'details');

        $this->assertSame([
            'unique_city' => ['details.city', 'name'],
            'by_profile_name' => ['profile.name'],
            'by_nickname' => ['nickname.first'],
        ], $this->indexAttributes($database));
        $this->assertCityStaysUnique($database);
    }

    public function testUpdatingTheKeyOfAnObjectAttributeRenamesTheIndexPathsUnderIt(): void
    {
        $database = $this->database();

        $database->updateAttribute(self::PEOPLE, 'profile', new Update(key: 'details'));

        $this->assertSame([
            'unique_city' => ['details.city', 'name'],
            'by_profile_name' => ['profile.name'],
            'by_nickname' => ['nickname.first'],
        ], $this->indexAttributes($database));
        $this->assertCityStaysUnique($database);
    }

    public function testRenamingAnAttributeThatIsNoObjectLeavesTheDottedKeysAfterIt(): void
    {
        $database = $this->database();

        $database->renameAttribute(self::PEOPLE, 'nickname', 'alias');

        $this->assertSame([
            'unique_city' => ['profile.city', 'name'],
            'by_profile_name' => ['profile.name'],
            'by_nickname' => ['nickname.first'],
        ], $this->indexAttributes($database), 'An index on an attribute whose own key starts with the renamed key and a dot must be left alone');
    }

    private function assertCityStaysUnique(Database $database): void
    {
        $database->createDocument(self::PEOPLE, new Document([Document::ID => 'ada', 'name' => 'Ada', 'details' => ['city' => 'Paris']]));

        $this->expectException(UniqueException::class);
        $database->createDocument(self::PEOPLE, new Document([Document::ID => 'other', 'name' => 'Ada', 'details' => ['city' => 'Paris']]));
    }

    /**
     * @return array<string, list<string>>
     */
    private function indexAttributes(Database $database): array
    {
        $attributes = [];
        foreach ($database->getCollection(self::PEOPLE)->indexes() as $index) {
            $attributes[$index->key] = $index->attributes;
        }

        return $attributes;
    }

    private function database(): Database
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = new Database(new Memory(), new Cache(new None()));
        $database
            ->setAuthorization($authorization)
            ->setDatabase('indexed_attribute_rename')
            ->setNamespace('indexed_attribute_rename_'.\uniqid());
        $database->create();

        $database->createCollection(Collection::create(
            id: self::PEOPLE,
            attributes: [
                Attribute::string(key: 'name', size: 64),
                Attribute::object(key: 'profile'),
                Attribute::string(key: 'profile.name', size: 64),
                Attribute::string(key: 'nickname', size: 64),
                Attribute::string(key: 'nickname.first', size: 64),
            ],
            indexes: [
                Index::unique(key: 'unique_city', attributes: ['profile.city', 'name']),
                Index::key(key: 'by_profile_name', attributes: ['profile.name']),
                Index::key(key: 'by_nickname', attributes: ['nickname.first']),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));

        return $database;
    }
}
