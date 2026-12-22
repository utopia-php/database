<?php

namespace Tests\Unit\Documents;

use DateTime;
use PHPUnit\Framework\MockObject\Stub;
use PHPUnit\Framework\TestCase;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Limits;
use Utopia\Database\Capability;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Query\Schema\ColumnType;

class UpdateDocumentLogicTest extends TestCase
{
    private function buildDatabase(Adapter&Stub $adapter): Database
    {
        $cache = new Cache(new None());
        $db = new Database($adapter, $cache);
        $db->getAuthorization()->addRole(Role::any()->toString());

        return $db;
    }

    private function makeAdapter(): Adapter&Stub
    {
        $adapter = self::createStub(Adapter::class);
        $adapter->method('hasSharedTables')->willReturn(false);
        $adapter->method('getTenant')->willReturn(null);
        $adapter->method('isTenantPerDocument')->willReturn(false);
        $adapter->method('getNamespace')->willReturn('');
        $adapter->method('limits')->willReturn(new Limits(
            string: 16777215,
            varchar: 16383,
            integer: 2147483647,
            bigInteger: 0,
            attributes: 0,
            indexes: 64,
            defaultAttributes: 0,
            defaultIndexes: 0,
            indexLength: 768,
            uidLength: 36,
            documentSize: 0,
            minDateTime: new DateTime('0000-01-01'),
            maxDateTime: new DateTime('9999-12-31'),
            idType: ColumnType::String,
            keywords: [],
            internalIndexKeys: [],
        ));
        $adapter->method('getCountOfAttributes')->willReturn(0);
        $adapter->method('getCountOfIndexes')->willReturn(0);
        $adapter->method('getAttributeWidth')->willReturn(0);
        $adapter->method('filter')->willReturnArgument(0);
        $adapter->method('supports')->willReturnCallback(function (Capability $cap) {
            return in_array($cap, [
                Capability::IndexKey,
                Capability::IndexArray,
                Capability::IndexUnique,
                Capability::DefinedAttributes,
            ]);
        });
        $adapter->method('startTransaction')->willReturn(true);
        $adapter->method('commitTransaction')->willReturn(true);
        $adapter->method('rollbackTransaction')->willReturn(true);
        $adapter->method('withTransaction')->willReturnCallback(function (callable $callback) {
            return $callback();
        });
        $adapter->method('updateDocument')->willReturnArgument(2);

        return $adapter;
    }

    /**
     * @param  array<int, Document>  $attributes
     * @param  array<int, string>  $collectionPermissions
     */
    private function setupCollectionAndDocument(
        Adapter&Stub $adapter,
        string $collectionId,
        Document $existingDoc,
        array $attributes = [],
        array $collectionPermissions = []
    ): void {
        if (empty($collectionPermissions)) {
            $collectionPermissions = [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any()),
            ];
        }

        $collection = new Document([
            '$id' => $collectionId,
            '$collection' => Database::METADATA,
            '$permissions' => $collectionPermissions,
            'name' => $collectionId,
            'attributes' => $attributes,
            'indexes' => [],
            'documentSecurity' => true,
        ]);

        $adapter->method('getDocument')->willReturnCallback(
            function (Document $col, string $docId) use ($collectionId, $collection, $existingDoc) {
                if ($col->getId() === Database::METADATA && $docId === $collectionId) {
                    return $collection;
                }
                if ($col->getId() === $collectionId && $docId === $existingDoc->getId()) {
                    return $existingDoc;
                }
                if ($col->getId() === Database::METADATA && $docId === Database::METADATA) {
                    return Database::collectionDefinition();
                }

                return new Document();
            }
        );
    }

    public function testUpdateDocumentSetsUpdatedAt(): void
    {
        $adapter = $this->makeAdapter();
        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$createdAt' => '2024-01-01T00:00:00.000+00:00',
            '$updatedAt' => '2024-01-01T00:00:00.000+00:00',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'old',
        ]);
        $attributes = [
            new Document(['$id' => 'name', 'key' => 'name', 'type' => 'string', 'size' => 128, 'required' => false, 'array' => false, 'signed' => true, 'filters' => []]),
        ];
        $this->setupCollectionAndDocument($adapter, 'testCol', $existing, $attributes);
        $db = $this->buildDatabase($adapter);

        $updated = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'new',
        ]);

        $result = $db->updateDocument('testCol', 'doc1', $updated);
        $this->assertNotSame('2024-01-01T00:00:00.000+00:00', $result->getUpdatedAt());
    }

    public function testUpdateDocumentChecksUpdatePermission(): void
    {
        $adapter = $this->makeAdapter();
        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'restricted',
            '$createdAt' => '2024-01-01T00:00:00.000+00:00',
            '$updatedAt' => '2024-01-01T00:00:00.000+00:00',
            '$permissions' => [Permission::update(Role::user('admin'))],
            'name' => 'old',
        ]);
        $attributes = [
            new Document(['$id' => 'name', 'key' => 'name', 'type' => 'string', 'size' => 128, 'required' => false, 'array' => false, 'signed' => true, 'filters' => []]),
        ];
        $this->setupCollectionAndDocument($adapter, 'restricted', $existing, $attributes, [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::user('admin')),
        ]);

        $db = new Database($adapter, new Cache(new None()));

        $this->expectException(AuthorizationException::class);
        $db->updateDocument('restricted', 'doc1', new Document([
            '$id' => 'doc1',
            '$collection' => 'restricted',
            'name' => 'new',
        ]));
    }

    public function testUpdateDocumentValidatesStructure(): void
    {
        $adapter = $this->makeAdapter();
        $attributes = [
            new Document(['$id' => 'title', 'key' => 'title', 'type' => 'string', 'size' => 5, 'required' => true, 'array' => false, 'signed' => true, 'filters' => []]),
        ];

        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$createdAt' => '2024-01-01T00:00:00.000+00:00',
            '$updatedAt' => '2024-01-01T00:00:00.000+00:00',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'ok',
        ]);

        $this->setupCollectionAndDocument($adapter, 'testCol', $existing, $attributes);
        $db = $this->buildDatabase($adapter);
        $db->setValidation(true);

        $updated = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'title' => 'this string is way too long for size 5',
        ]);

        $this->expectException(StructureException::class);
        $db->updateDocument('testCol', 'doc1', $updated);
    }

    public function testUpdateDocumentDetectsNoChangesAndPreservesUpdatedAt(): void
    {
        $adapter = $this->makeAdapter();
        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$createdAt' => '2024-01-01T00:00:00.000+00:00',
            '$updatedAt' => '2024-01-01T00:00:00.000+00:00',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'same',
        ]);
        $attributes = [
            new Document(['$id' => 'name', 'key' => 'name', 'type' => 'string', 'size' => 128, 'required' => false, 'array' => false, 'signed' => true, 'filters' => []]),
        ];
        $this->setupCollectionAndDocument($adapter, 'testCol', $existing, $attributes);
        $db = $this->buildDatabase($adapter);

        $noChange = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'same',
        ]);

        $result = $db->updateDocument('testCol', 'doc1', $noChange);
        $this->assertSame('2024-01-01T00:00:00.000+00:00', $result->getUpdatedAt());
    }

    public function testUpdateDocumentWithNestedDocumentsDetectsNoChangesAndPreservesUpdatedAt(): void
    {
        $adapter = $this->makeAdapter();
        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$createdAt' => '2024-01-01T00:00:00.000+00:00',
            '$updatedAt' => '2024-01-01T00:00:00.000+00:00',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'labels' => ['vip'],
            'children' => [new Document(['$id' => 'child1', '$collection' => 'children', 'identifier' => 'a@example.com'])],
        ]);
        $attributes = [
            new Document(['$id' => 'labels', 'key' => 'labels', 'type' => 'string', 'size' => 128, 'required' => false, 'array' => true, 'signed' => true, 'filters' => []]),
            new Document(['$id' => 'children', 'key' => 'children', 'type' => 'string', 'size' => 16384, 'required' => false, 'array' => false, 'signed' => true, 'filters' => []]),
        ];
        $this->setupCollectionAndDocument($adapter, 'testCol', $existing, $attributes);
        $db = $this->buildDatabase($adapter);

        $result = $db->updateDocument('testCol', 'doc1', new Document(['labels' => ['vip']]));
        $this->assertSame('2024-01-01T00:00:00.000+00:00', $result->getUpdatedAt(), 'a nested document rebuilt by the merge counted as a change');

        $result = $db->updateDocument('testCol', 'doc1', new Document(['labels' => ['vip', 'new']]));
        $this->assertNotSame('2024-01-01T00:00:00.000+00:00', $result->getUpdatedAt());
    }

    public function testUpdateDocumentWithUnchangedNestedDocumentsNeedsOnlyReadPermission(): void
    {
        $adapter = $this->makeAdapter();
        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'readOnly',
            '$createdAt' => '2024-01-01T00:00:00.000+00:00',
            '$updatedAt' => '2024-01-01T00:00:00.000+00:00',
            '$permissions' => [Permission::read(Role::any())],
            'labels' => ['vip'],
            'children' => [new Document(['$id' => 'child1', '$collection' => 'children', 'identifier' => 'a@example.com'])],
        ]);
        $attributes = [
            new Document(['$id' => 'labels', 'key' => 'labels', 'type' => 'string', 'size' => 128, 'required' => false, 'array' => true, 'signed' => true, 'filters' => []]),
            new Document(['$id' => 'children', 'key' => 'children', 'type' => 'string', 'size' => 16384, 'required' => false, 'array' => false, 'signed' => true, 'filters' => []]),
        ];
        $this->setupCollectionAndDocument($adapter, 'readOnly', $existing, $attributes, [
            Permission::read(Role::any()),
        ]);
        $db = $this->buildDatabase($adapter);

        $result = $db->updateDocument('readOnly', 'doc1', new Document(['labels' => ['vip']]));
        $this->assertSame('2024-01-01T00:00:00.000+00:00', $result->getUpdatedAt());

        $this->expectException(AuthorizationException::class);
        $db->updateDocument('readOnly', 'doc1', new Document(['labels' => ['vip', 'new']]));
    }

    public function testUpdateDocumentRequiresId(): void
    {
        $adapter = $this->makeAdapter();
        $adapter->method('getDocument')->willReturn(new Document());
        $db = $this->buildDatabase($adapter);

        $this->expectException(DatabaseException::class);
        $this->expectExceptionMessage('Must define $id attribute');
        $db->updateDocument('testCol', '', new Document([]));
    }

    public function testUpdateDocumentReturnsEmptyForMissingDocument(): void
    {
        $adapter = $this->makeAdapter();
        $collection = new Document([
            '$id' => 'testCol',
            '$collection' => Database::METADATA,
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::create(Role::any()),
                Permission::update(Role::any()),
            ],
            'name' => 'testCol',
            'attributes' => [],
            'indexes' => [],
            'documentSecurity' => true,
        ]);
        $adapter->method('getDocument')->willReturnCallback(
            function (Document $col, string $docId) use ($collection) {
                if ($col->getId() === Database::METADATA && $docId === 'testCol') {
                    return $collection;
                }

                return new Document();
            }
        );

        $db = $this->buildDatabase($adapter);

        $result = $db->updateDocument('testCol', 'nonexistent', new Document([
            '$id' => 'nonexistent',
        ]));
        $this->assertTrue($result->isEmpty());
    }

    public function testUpdateDocumentPreservesCreatedAt(): void
    {
        $adapter = $this->makeAdapter();
        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$createdAt' => '2020-06-15T12:00:00.000+00:00',
            '$updatedAt' => '2020-06-15T12:00:00.000+00:00',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'old',
        ]);
        $attributes = [
            new Document(['$id' => 'name', 'key' => 'name', 'type' => 'string', 'size' => 128, 'required' => false, 'array' => false, 'signed' => true, 'filters' => []]),
        ];
        $this->setupCollectionAndDocument($adapter, 'testCol', $existing, $attributes);
        $db = $this->buildDatabase($adapter);

        $updated = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'new',
        ]);

        $result = $db->updateDocument('testCol', 'doc1', $updated);
        $this->assertSame('2020-06-15T12:00:00.000+00:00', $result->getCreatedAt());
    }

    public function testUpdateDocumentPermissionChangeIsHandled(): void
    {
        $adapter = $this->makeAdapter();
        $existing = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$createdAt' => '2024-01-01T00:00:00.000+00:00',
            '$updatedAt' => '2024-01-01T00:00:00.000+00:00',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'same',
        ]);
        $attributes = [
            new Document(['$id' => 'name', 'key' => 'name', 'type' => 'string', 'size' => 128, 'required' => false, 'array' => false, 'signed' => true, 'filters' => []]),
        ];
        $this->setupCollectionAndDocument($adapter, 'testCol', $existing, $attributes);
        $db = $this->buildDatabase($adapter);

        $updated = new Document([
            '$id' => 'doc1',
            '$collection' => 'testCol',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())],
            'name' => 'same',
        ]);

        $result = $db->updateDocument('testCol', 'doc1', $updated);
        $this->assertNotEmpty($result->getId());
    }
}
