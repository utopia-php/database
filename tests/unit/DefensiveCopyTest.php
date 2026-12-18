<?php

namespace Tests\Unit;

use PDO;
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
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\OrderDirection;

final class DefensiveCopyTest extends TestCase
{
    public function testCreateCollectionLeavesCallerDefinitionsUntouched(): void
    {
        $attributes = $this->attributes();
        $indexes = $this->indexes();
        $definitions = $this->snapshot($attributes, $indexes);

        $first = $this->database(new SQLite(new PDO('sqlite::memory:')))
            ->createCollection(Collection::create(id: 'databases', attributes: $attributes, indexes: $indexes));

        $this->assertSame($definitions, $this->snapshot($attributes, $indexes), 'createCollection() rewrote the definitions it was given');

        $second = $this->database(new Memory())
            ->createCollection(Collection::create(id: 'databases', attributes: $attributes, indexes: $indexes));
        $fresh = $this->database(new Memory())
            ->createCollection(Collection::create(id: 'databases', attributes: $this->attributes(), indexes: $this->indexes()));

        $this->assertSame($definitions, $this->snapshot($attributes, $indexes), 'createCollection() rewrote the definitions it was given');
        $this->assertSame($this->snapshot($fresh->attributes(), $fresh->indexes()), $this->snapshot($second->attributes(), $second->indexes()));
        $this->assertSame($this->snapshot($first->attributes(), $first->indexes()), $this->snapshot($second->attributes(), $second->indexes()));

        $this->assertSame(['datetime'], $second->attributes()[2]->filters);
        $this->assertSame([null], $second->indexes()[0]->lengths);
        $this->assertSame([OrderDirection::Asc], $second->indexes()[0]->orders);
        $this->assertSame([Database::MAX_ARRAY_INDEX_LENGTH], $second->indexes()[1]->lengths);
        $this->assertSame([null], $second->indexes()[1]->orders);
    }

    public function testCreateAttributeLeavesCallerAttributeUntouched(): void
    {
        $database = $this->database(new Memory());
        $database->createCollection(Collection::create(id: 'events'));
        $attribute = Attribute::datetime(key: 'startsAt');
        $definition = $attribute->toDocument()->getArrayCopy();

        $database->createAttribute('events', $attribute);

        $this->assertSame($definition, $attribute->toDocument()->getArrayCopy());
        $this->assertSame(['datetime'], $database->getCollection('events')->attributes()[0]->filters);
    }

    public function testCreateAttributesLeavesCallerAttributesUntouched(): void
    {
        $database = $this->database(new Memory());
        $database->createCollection(Collection::create(id: 'events'));
        $attributes = [Attribute::datetime(key: 'endsAt'), Attribute::string(key: 'label', size: 32)];
        $definitions = $this->snapshot($attributes, []);

        $database->createAttributes('events', $attributes);

        $this->assertSame($definitions, $this->snapshot($attributes, []));
        $this->assertSame(['datetime'], $database->getCollection('events')->attributes()[0]->filters);
    }

    public function testCreateIndexLeavesCallerIndexUntouched(): void
    {
        $database = $this->database(new Memory());
        $database->createCollection(Collection::create(id: 'events', attributes: [Attribute::string(key: 'tags', size: 64, array: true)]));
        $index = Index::key(key: '_key_tags', attributes: ['tags'], lengths: [64], orders: [OrderDirection::Desc]);
        $definition = $index->toDocument()->getArrayCopy();

        $database->createIndex('events', $index);

        $this->assertSame($definition, $index->toDocument()->getArrayCopy());
        $stored = $database->getCollection('events')->indexes()[0];
        $this->assertSame([Database::MAX_ARRAY_INDEX_LENGTH], $stored->lengths);
        $this->assertSame([null], $stored->orders);
    }

    public function testUpdateDocumentsLeavesCallerUpdatesUntouched(): void
    {
        $database = $this->database(new Memory());
        $filters = FilterRegistry::filters();
        $defaults = FilterRegistry::defaultsRegistered();

        try {
            $this->assertUpdateDocumentsLeavesUpdatesUntouched($database);
        } finally {
            FilterRegistry::restore($filters, $defaults);
        }
    }

    private function assertUpdateDocumentsLeavesUpdatesUntouched(Database $database): void
    {
        $database->addFilter(
            'encrypt',
            fn (mixed $value, Document $document): string => (\is_scalar($value) ? (string) $value : '').'@'.$document->getId(),
            fn (mixed $value): mixed => $value,
        );
        $database->getAuthorization()->addRole(Role::any()->toString());
        $database->createCollection(Collection::create(id: 'secrets', attributes: [
            Attribute::string(key: 'secret', size: 100, filters: ['encrypt']),
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
        ]));
        $database->createDocument('secrets', new Document(['$id' => 'one', 'secret' => 'before', 'name' => 'before']));

        // Mirror replays the same update on its destination, so the one given must come back as it was given
        $updates = new Document(['$id' => 'ignored', 'secret' => 'after', 'name' => 'after']);
        $given = $updates->getArrayCopy();

        $this->assertSame(1, $database->updateDocuments('secrets', $updates));

        $this->assertSame($given, $updates->getArrayCopy());
        $this->assertSame('after@one', $database->getDocument('secrets', 'one')->getAttribute('secret'));
    }

    private function database(Adapter $adapter): Database
    {
        $database = new Database($adapter, new Cache(new None()));
        $database
            ->setDatabase('definitions')
            ->setNamespace('definitions_'.\uniqid())
            ->setAuthorization(new Authorization());
        $database->create();

        return $database;
    }

    /**
     * @return list<Attribute>
     */
    private function attributes(): array
    {
        return [
            Attribute::string(key: 'name', size: 256, required: true),
            Attribute::string(key: 'tags', size: 64, array: true),
            Attribute::datetime(key: 'expiresAt'),
        ];
    }

    /**
     * @return list<Index>
     */
    private function indexes(): array
    {
        return [
            Index::key(key: '_key_name', attributes: ['name'], lengths: [256], orders: [OrderDirection::Asc]),
            Index::key(key: '_key_tags', attributes: ['tags'], lengths: [64], orders: [OrderDirection::Desc]),
        ];
    }

    /**
     * @param  array<Attribute>  $attributes
     * @param  array<Index>  $indexes
     * @return array{attributes: list<array<string, mixed>>, indexes: list<array<string, mixed>>}
     */
    private function snapshot(array $attributes, array $indexes): array
    {
        return [
            'attributes' => \array_values(\array_map(static fn (Attribute $attribute): array => $attribute->toDocument()->getArrayCopy(), $attributes)),
            'indexes' => \array_values(\array_map(static fn (Index $index): array => $index->toDocument()->getArrayCopy(), $indexes)),
        ];
    }
}
