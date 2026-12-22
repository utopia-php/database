<?php

namespace Tests\Unit\Attributes;

use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Attribute\Update;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Format;
use Utopia\Database\Index;
use Utopia\Database\Mirror;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;
use Utopia\Query\Schema\ColumnType;

final class UpdateAttributeTest extends TestCase
{
    public function testNullFieldsKeepTheirValues(): void
    {
        $database = $this->database();

        $updated = $database->updateAttribute('items', 'name', new Update(size: 128));

        $this->assertSame(128, $updated->size);
        $this->assertSame('none', $updated->default);
        $this->assertFalse($updated->required);
        $this->assertSame(ColumnType::String, $updated->type);
        $this->assertSame($updated->toDocument()->getArrayCopy(), $this->stored($database, 'name')->toDocument()->getArrayCopy());
    }

    public function testANullDefaultClearsTheDefault(): void
    {
        $database = $this->database();

        $updated = $database->updateAttribute('items', 'name', new Update(default: null));

        $this->assertNull($updated->default);
        $this->assertNull($this->stored($database, 'name')->default);
    }

    public function testADefaultIsSet(): void
    {
        $database = $this->database();

        $database->updateAttribute('items', 'name', new Update(default: 'other'));

        $this->assertSame('other', $this->stored($database, 'name')->default);
    }

    public function testADefaultOnARequiredAttributeIsRefused(): void
    {
        $database = $this->database();

        try {
            $database->updateAttribute('items', 'code', new Update(default: 'x'));
            $this->fail('Expected a default on a required attribute to be refused');
        } catch (DatabaseException $error) {
            $this->assertSame('Cannot set a default value on a required attribute', $error->getMessage());
        }

        $this->assertNull($this->stored($database, 'code')->default);
    }

    public function testARequiredAttributeTakesADefaultWhenMadeOptionalInTheSameUpdate(): void
    {
        $database = $this->database();

        $updated = $database->updateAttribute('items', 'code', new Update(required: false, default: 'x'));

        $this->assertFalse($updated->required);
        $this->assertSame('x', $this->stored($database, 'code')->default);
    }

    public function testMakingAnAttributeRequiredClearsItsDefault(): void
    {
        $database = $this->database();

        $updated = $database->updateAttribute('items', 'name', new Update(required: true));

        $this->assertTrue($updated->required);
        $this->assertNull($updated->default);
        $this->assertNull($this->stored($database, 'name')->default);
    }

    public function testMakingAnAttributeOptionalRelaxesItsColumn(): void
    {
        $database = $this->database(new class () extends Memory {
            private bool $codeNullable = false;

            #[\Override]
            public function relaxAttributeRequired(string $collection, string $id): bool
            {
                $this->codeNullable = $this->codeNullable || $id === 'code';

                return parent::relaxAttributeRequired($collection, $id);
            }

            #[\Override]
            public function createDocument(Document $collection, Document $document): Document
            {
                if ($collection->getId() === 'items' && ! $this->codeNullable && $document->getAttribute('code') === null) {
                    throw new DatabaseException('Column code is NOT NULL');
                }

                return parent::createDocument($collection, $document);
            }
        });

        $database->updateAttribute('items', 'code', new Update(required: false));

        $created = $database->createDocument('items', new Document([
            '$permissions' => [Permission::read(Role::any())],
        ]));

        $this->assertNull($created->getAttribute('code'));
        $this->assertFalse($this->stored($database, 'code')->required);
        $this->assertNull($database->getDocument('items', $created->getId())->getAttribute('code'));
    }

    public function testAnExplicitDefaultWhileMakingAnAttributeRequiredIsRefused(): void
    {
        $database = $this->database();

        try {
            $database->updateAttribute('items', 'name', new Update(required: true, default: 'kept'));
            $this->fail('Expected a default together with required: true to be refused');
        } catch (DatabaseException $error) {
            $this->assertSame('Cannot set a default value on a required attribute', $error->getMessage());
        }

        $stored = $this->stored($database, 'name');
        $this->assertFalse($stored->required);
        $this->assertSame('none', $stored->default);
    }

    public function testMakingAnAttributeRequiredWithANullDefaultIsAccepted(): void
    {
        $database = $this->database();

        $updated = $database->updateAttribute('items', 'name', new Update(required: true, default: null));

        $this->assertTrue($updated->required);
        $this->assertNull($this->stored($database, 'name')->default);
    }

    public function testFormatAndFiltersAreReplaced(): void
    {
        $database = $this->database();

        $database->updateAttribute('items', 'name', new Update(format: null, filters: ['json']));

        $stored = $this->stored($database, 'name');
        $this->assertNull($stored->format);
        $this->assertSame(['json'], $stored->filters);
    }

    public function testAnUnknownFormatIsRefused(): void
    {
        $this->expectException(DatabaseException::class);

        $this->database()->updateAttribute('items', 'name', new Update(format: new Format('not-registered')));
    }

    public function testAMissingAttributeIsNotFound(): void
    {
        $this->expectException(NotFoundException::class);

        $this->database()->updateAttribute('items', 'missing', new Update(required: true));
    }

    public function testAMissingCollectionIsNotFound(): void
    {
        $this->expectException(NotFoundException::class);

        $this->database()->updateAttribute('missing', 'name', new Update(required: true));
    }

    public function testAnEmptyUpdateChangesNothing(): void
    {
        $database = $this->database();
        $before = $this->stored($database, 'name')->toDocument()->getArrayCopy();

        $updated = $database->updateAttribute('items', 'name', new Update());

        $this->assertSame($before, $updated->toDocument()->getArrayCopy());
        $this->assertSame($before, $this->stored($database, 'name')->toDocument()->getArrayCopy());
    }

    public function testAnAttributeUnderTwinIndexesAShrinkLeftIsUpdated(): void
    {
        $database = $this->database();
        $database->createAttribute('items', Attribute::string('extra', 64));
        $database->createIndexes('items', [
            Index::key('pair', ['name', 'extra']),
            Index::unique('single', ['name']),
            Index::key('triple', ['name', 'code', 'extra']),
            Index::key('reversed', ['code', 'name']),
        ]);
        $database->deleteAttribute('items', 'extra');

        $this->assertSame(
            [['pair', ['name']], ['single', ['name']], ['triple', ['name', 'code']], ['reversed', ['code', 'name']]],
            \array_map(static fn (Index $index): array => [$index->key, $index->attributes], $database->getCollection('items')->indexes()),
            'the shrink must leave a key and unique twin on [name] and a reordered twin on [name, code]',
        );

        $this->assertSame(128, $database->updateAttribute('items', 'name', new Update(size: 128))->size);
        $this->assertSame(32, $database->updateAttribute('items', 'code', new Update(size: 32))->size);
        $this->assertSame(128, $this->stored($database, 'name')->size);
        $this->assertSame(32, $this->stored($database, 'code')->size);
    }

    public function testUpdatingAnAttributeRevalidatesOnlyTheIndexesThatNameIt(): void
    {
        $database = $this->database();
        $database->createCollection(Collection::create('books', attributes: [Attribute::string('title', 64)]));
        $database->createRelationship('items', Relationship::oneToMany(relatedCollection: 'books', key: 'books', twoWay: true, twoWayKey: 'item'));
        $database->skipValidation(fn (): Index => $database->createIndex('items', Index::key(key: 'legacy', attributes: ['books', 'name'])));

        $this->assertSame(32, $database->updateAttribute('items', 'code', new Update(size: 32))->size, 'an index that does not name the attribute must not block its update');

        try {
            $database->updateAttribute('items', 'name', new Update(size: 128));
            $this->fail('an index naming a relationship without a column must refuse an update to its other attributes');
        } catch (IndexException $error) {
            $this->assertSame('Cannot index relationship "books": its value is stored on the related collection.', $error->getMessage());
        }

        $this->assertSame(64, $this->stored($database, 'name')->size, 'the refused update must leave the attribute as it was');
    }

    public function testRenamingAnObjectAttributeUnderAnIndexedPathIsRefused(): void
    {
        $database = $this->database();
        $database->createAttribute('items', Attribute::object('meta'));
        $database->createIndex('items', Index::key('by_city', ['meta.city']));

        try {
            $database->updateAttribute('items', 'meta', new Update(key: 'details'));
            $this->fail('renaming an object attribute must be refused while an index still names a path under it');
        } catch (IndexException $error) {
            $this->assertSame('Invalid index attribute "meta.city" not found', $error->getMessage());
        }

        $this->assertSame('meta', $this->stored($database, 'meta')->key, 'the refused rename must leave the attribute as it was');
        $this->assertSame(
            [['by_city', ['meta.city']]],
            \array_map(static fn (Index $index): array => [$index->key, $index->attributes], $database->getCollection('items')->indexes()),
            'the refused rename must leave the index path as it was',
        );
    }

    public function testTheMirrorReplicatesAnUpdate(): void
    {
        $destination = new Database(new Memory(), new Cache(new None()));
        $mirror = new Mirror(new Database(new Memory(), new Cache(new None())), $destination);
        $mirror
            ->setAuthorization(new Authorization())
            ->setDatabase('update_attribute')
            ->setNamespace('update_attribute_'.\uniqid());
        $destination->setAuthorization(new Authorization());
        $mirror->create();
        $mirror->createCollection($this->items());

        $mirror->updateAttribute('items', 'code', new Update(required: false, default: 'x'));
        $mirror->updateAttribute('items', 'name', new Update(default: null));

        $this->assertSame('x', $this->stored($destination, 'code')->default);
        $this->assertFalse($this->stored($destination, 'code')->required);
        $this->assertNull($this->stored($destination, 'name')->default);
        $this->assertSame('x', $this->stored($mirror->getSource(), 'code')->default);
    }

    private function database(?Adapter $adapter = null): Database
    {
        $database = new Database($adapter ?? new Memory(), new Cache(new None()));
        $database
            ->setAuthorization(new Authorization())
            ->setDatabase('update_attribute')
            ->setNamespace('update_attribute_'.\uniqid());
        $database->create();
        $database->createCollection($this->items());

        return $database;
    }

    private function items(): Collection
    {
        return Collection::create(
            'items',
            attributes: [
                Attribute::string('name', 64, default: 'none'),
                Attribute::string('code', 16, required: true),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
            documentSecurity: true,
        );
    }

    private function stored(Database $database, string $key): Attribute
    {
        foreach ($database->getCollection('items')->attributes() as $attribute) {
            if ($attribute->key === $key) {
                return $attribute;
            }
        }

        $this->fail('Attribute '.$key.' is missing from the collection metadata');
    }
}
