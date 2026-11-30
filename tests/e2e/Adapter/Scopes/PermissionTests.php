<?php

namespace Tests\E2E\Adapter\Scopes;

use Exception;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Adapter\Mongo;
use Utopia\Database\Adapter\SQL;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Change;
use Utopia\Database\Collection;
use Utopia\Database\Collection\Update;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Hook\Tenancy;
use Utopia\Database\Id;
use Utopia\Database\Permission;
use Utopia\Database\PermissionType;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipDeleteAction;
use Utopia\Database\RelationshipType;
use Utopia\Database\Role;
use Utopia\Database\Storage;

trait PermissionTests
{
    public function testUpdatingASharedDefinitionKeepsItsPermissionRowsTenantless(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        // Only the SQL adapters keep permissions in a side table that carries
        // its own tenant column; Mongo stores them on the document itself.
        if (! $database->hasSharedTables() || ! $database->getAdapter() instanceof SQL) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $tenant = $database->getTenant();
        $collection = 'sharedDefinitionPerms';

        try {
            // A shared pool's system collections are created once with no
            // tenant, so every tenant on the pool reads the one definition.
            $database->setTenant(null);
            $database->createCollection(Collection::create(
                id: $collection,
                permissions: [Permission::read(Role::any())],
                documentSecurity: false,
            ));

            // A per-project pass rewrites that definition while it holds one
            // project's tenant. The rows it writes belong to the document, not
            // to whoever happened to be selected.
            $database->setTenant(989);
            $database->updateDocument(Database::METADATA, $collection, new Document([
                '$id' => $collection,
                '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            ]));

            // Permission filtering reads the permission rows, so tenanting them
            // to 989 hides the shared definition from every other tenant.
            $database->setTenant(990);
            $found = $database->find(Database::METADATA, [Query::equal('$id', [$collection])]);

            $this->assertCount(
                1,
                $found,
                'A shared definition updated under one tenant must stay visible to the rest of the pool.',
            );
        } finally {
            $database->setTenant($tenant);
        }
    }

    public function testUpsertedPermissionsAreStoredUnderTheTenant(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();

        if (! $database->hasSharedTables() || ! $adapter instanceof SQL) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'upsertPermsTenant';
        $reader = Role::user('upsertReader');

        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'title', size: 64)],
            permissions: [
                Permission::create(Role::any()),
                Permission::update(Role::any()),
            ],
            documentSecurity: true,
        ));

        // An adapter that has not written yet, like every one a pool lends out, holds no tenant hook.
        $adapter->removeWriteHook(Tenancy::class);

        $database->upsertDocuments($collection, [new Document([
            '$id' => 'upserted',
            'title' => 'upserted',
            '$permissions' => [Permission::read($reader)],
        ])]);

        $authorization = $database->getAuthorization();

        $stored = $authorization->skip(static function () use ($adapter, $collection): array {
            $statement = $adapter->builder()->from(Storage::permissionsTable($collection))
                ->select([Storage::PERMISSIONS_TYPE, Storage::PERMISSIONS_PERMISSION])
                ->filter([Query::equal(Storage::PERMISSIONS_DOCUMENT, ['upserted'])])
                ->build();

            return \array_map(
                static fn (Document $row): array => $row->getArrayCopy(),
                $adapter->rawQuery($statement->query, $statement->bindings),
            );
        });

        $this->assertSame(
            [[Storage::PERMISSIONS_TYPE => PermissionType::Read->value, Storage::PERMISSIONS_PERMISSION => $reader->toString()]],
            $stored,
            'An upsert must store its permission rows under the tenant, where the permission hook and filter look for them',
        );

        $roles = $authorization->getRoles();
        $authorization->cleanRoles();
        $authorization->addRole($reader->toString());

        try {
            $found = $database->find($collection);
            $count = $database->count($collection);
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }
        }

        $this->assertSame(
            ['upserted'],
            \array_map(static fn (Document $document): string => $document->getId(), $found),
            'A reader holding the document read permission must find an upserted document',
        );
        $this->assertSame(1, $count);
    }

    public function testAnAdapterUpsertStoresADocumentWithoutATenantUnderTheSelectedTenant(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();

        if (! $database->hasSharedTables() || ! $adapter instanceof SQL) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'upsertRowTenant';

        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'title', size: 64)],
            permissions: [Permission::read(Role::any())],
            documentSecurity: false,
        ));

        $adapter->upsertDocuments($database->getCollection($collection), [
            new Change(new Document(), new Document([
                '$id' => 'upserted',
                'title' => 'upserted',
                '$permissions' => [Permission::read(Role::any())],
            ])),
        ]);

        $this->assertSame(
            'upserted',
            $database->getDocument($collection, 'upserted')->getAttribute('title'),
            'A document without a tenant is stored under the selected tenant, as createDocuments() stores it',
        );
    }

    public function testTenantPerDocumentUpsertWithoutASelectedTenantAppliesPermissionsUnderTheDocumentTenant(): void
    {
        $this->withTenantPerDocumentNotes('tpdRevokeNoTenant', function (Database $database): void {
            $database->upsertDocuments('notes', [$this->tenantPerDocumentNote(5, ['alice'])]);

            $this->assertTenantPerDocumentRevokedBobUnderTenant5($database);
        });
    }

    public function testTenantPerDocumentUpsertUnderAnotherSelectedTenantAppliesPermissionsUnderTheDocumentTenant(): void
    {
        $this->withTenantPerDocumentNotes('tpdRevokeOtherTenant', function (Database $database): void {
            $database->withTenant(
                6,
                fn (): int => $database->upsertDocuments('notes', [$this->tenantPerDocumentNote(5, ['alice'])]),
            );

            $this->assertTenantPerDocumentRevokedBobUnderTenant5($database);
        });
    }

    public function testTenantPerDocumentUpsertBatchAppliesPermissionsPerDocumentTenant(): void
    {
        $this->withTenantPerDocumentNotes('tpdRevokeBatch', function (Database $database): void {
            $database->upsertDocuments('notes', [
                $this->tenantPerDocumentNote(5, ['alice']),
                $this->tenantPerDocumentNote(6, ['alice', 'bob'], 'retitled'),
            ]);

            $this->assertTenantPerDocumentRevokedBobUnderTenant5($database);
        });
    }

    public function testTenantPerDocumentRolledBackUpsertRestoresPermissionsUnderTheDocumentTenant(): void
    {
        $this->withTenantPerDocumentNotes('tpdRevokeRollback', function (Database $database): void {
            try {
                $database->withTransaction(function () use ($database): void {
                    $database->upsertDocuments('notes', [$this->tenantPerDocumentNote(5, ['alice'])]);

                    throw new Exception('Roll the revoke back');
                });
            } catch (Exception $exception) {
                $this->assertSame('Roll the revoke back', $exception->getMessage());
            }

            if ($database->getAdapter() instanceof SQL) {
                $this->assertSame(
                    [5 => ['user:alice', 'user:bob'], 6 => ['user:alice', 'user:bob']],
                    $this->tenantPerDocumentGrants($database),
                );
            }
            $this->assertSame(
                [5 => ['note'], 6 => ['note']],
                $this->tenantPerDocumentReadable($database, 'bob'),
                'A rolled back revoke must restore the grant under the document\'s own tenant',
            );
        });
    }

    /**
     * Runs a scenario in a schema of its own where no tenant is selected and each document carries
     * its own: tenants 5 and 6 each hold a document `note` that alice and bob can read.
     *
     * @param  callable(Database): void  $scenario
     */
    private function withTenantPerDocumentNotes(string $schema, callable $scenario): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();

        if (
            ! $database->hasSharedTables()
            || ! $adapter->hasFeature(Feature\Upserts::class)
            || ! $adapter->supports(Capability::Schemas)
        ) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $tenantPerDocument = $database->isTenantPerDocument();
        $tenant = $database->getTenant();
        $namespace = $database->getNamespace();
        $current = $database->getDatabase();
        $schema .= '_'.static::getTestToken();

        if ($database->exists($schema)) {
            $database->delete($schema);
        }

        try {
            $database
                ->setDatabase($schema)
                ->setNamespace('')
                ->setTenant(null)
                ->create();

            $database->createCollection(Collection::create(
                id: 'notes',
                attributes: [Attribute::string(key: 'title', size: 64)],
                permissions: [
                    Permission::create(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                documentSecurity: true,
            ));

            $database->setTenantPerDocument(true);
            foreach ([5, 6] as $documentTenant) {
                $database->createDocument('notes', $this->tenantPerDocumentNote($documentTenant, ['alice', 'bob']));
            }

            $this->assertSame(
                [5 => ['note'], 6 => ['note']],
                $this->tenantPerDocumentReadable($database, 'bob'),
                'A document created with no tenant selected must be readable through its grants under its own tenant',
            );

            $scenario($database);
        } finally {
            $database
                ->setTenantPerDocument($tenantPerDocument)
                ->setTenant($tenant)
                ->setNamespace($namespace)
                ->setDatabase($current);
        }
    }

    private function assertTenantPerDocumentRevokedBobUnderTenant5(Database $database): void
    {
        if ($database->getAdapter() instanceof SQL) {
            $this->assertSame(
                [5 => ['user:alice'], 6 => ['user:alice', 'user:bob']],
                $this->tenantPerDocumentGrants($database),
                'Revoking bob on tenant 5\'s document must remove tenant 5\'s row and no other tenant\'s',
            );
        }
        $this->assertSame([5 => [], 6 => ['note']], $this->tenantPerDocumentReadable($database, 'bob'));
        $this->assertSame([5 => ['note'], 6 => ['note']], $this->tenantPerDocumentReadable($database, 'alice'));
    }

    /**
     * @param  list<string>  $readers
     */
    private function tenantPerDocumentNote(int $tenant, array $readers, string $title = 'first'): Document
    {
        return new Document([
            '$id' => 'note',
            '$tenant' => $tenant,
            'title' => $title,
            '$permissions' => \array_map(
                static fn (string $reader): string => Permission::read(Role::user($reader)),
                $readers,
            ),
        ]);
    }

    /**
     * @return array<int, list<string>>
     */
    private function tenantPerDocumentReadable(Database $database, string $reader): array
    {
        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $authorization->cleanRoles();
        $authorization->addRole(Role::user($reader)->toString());

        try {
            $readable = [];
            foreach ([5, 6] as $tenant) {
                $readable[$tenant] = $this->documentIds($database->withTenant($tenant, fn (): array => $database->find('notes')));
            }

            return $readable;
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }
        }
    }

    /**
     * @return array<int, list<string>>
     */
    private function tenantPerDocumentGrants(Database $database): array
    {
        $adapter = $database->getAdapter();
        $this->assertInstanceOf(SQL::class, $adapter);

        $grants = [];
        foreach ([5, 6] as $tenant) {
            $statement = $database->withTenant($tenant, fn () => $adapter->builder()->from(Storage::permissionsTable('notes'))
                ->select([Storage::PERMISSIONS_PERMISSION])
                ->filter([
                    Query::equal(Storage::PERMISSIONS_DOCUMENT, ['note']),
                    Query::equal(Storage::PERMISSIONS_TYPE, [PermissionType::Read->value]),
                ])
                ->build());

            $permissions = [];
            foreach ($adapter->rawQuery($statement->query, $statement->bindings) as $row) {
                $permission = $row->getAttribute(Storage::PERMISSIONS_PERMISSION);
                $this->assertIsString($permission);
                $permissions[] = $permission;
            }
            \sort($permissions);
            $grants[$tenant] = $permissions;
        }

        return $grants;
    }

    private static string $collSecurityCollection = '';

    private static string $collSecurityParentCollection = '';

    private static string $collSecurityOneToOneCollection = '';

    private static string $collSecurityOneToManyCollection = '';

    private static string $collUpdateCollection = '';

    protected function getCollSecurityCollection(): string
    {
        if (self::$collSecurityCollection === '') {
            self::$collSecurityCollection = 'collectionSecurity_' . uniqid();
        }
        return self::$collSecurityCollection;
    }

    protected function getCollSecurityParentCollection(): string
    {
        if (self::$collSecurityParentCollection === '') {
            self::$collSecurityParentCollection = 'csParent_' . uniqid();
        }
        return self::$collSecurityParentCollection;
    }

    protected function getCollSecurityOneToOneCollection(): string
    {
        if (self::$collSecurityOneToOneCollection === '') {
            self::$collSecurityOneToOneCollection = 'csO2O_' . uniqid();
        }
        return self::$collSecurityOneToOneCollection;
    }

    protected function getCollSecurityOneToManyCollection(): string
    {
        if (self::$collSecurityOneToManyCollection === '') {
            self::$collSecurityOneToManyCollection = 'csO2M_' . uniqid();
        }
        return self::$collSecurityOneToManyCollection;
    }

    protected function getCollUpdateCollection(): string
    {
        if (self::$collUpdateCollection === '') {
            self::$collUpdateCollection = 'collectionUpdate_' . uniqid();
        }
        return self::$collUpdateCollection;
    }

    private static bool $collPermFixtureInit = false;

    /** @var array{collectionId: string, docId: string}|null */
    private static ?array $collPermFixtureData = null;

    private static bool $relPermFixtureInit = false;

    /** @var array{collectionId: string, oneToOneId: string, oneToManyId: string, docId: string}|null */
    private static ?array $relPermFixtureData = null;

    private static bool $collUpdateFixtureInit = false;

    /** @var array{collectionId: string}|null */
    private static ?array $collUpdateFixtureData = null;

    /**
     * Create the $this->getCollSecurityCollection() collection with a document.
     * Combines the setup from testCollectionPermissions + testCollectionPermissionsCreateWorks.
     *
     * @return array{collectionId: string, docId: string}
     */
    protected function initCollectionPermissionFixture(): array
    {
        if (self::$collPermFixtureInit && self::$collPermFixtureData !== null) {
            /** @var Database $database */
            $database = $this->getDatabase();
            $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());
            $doc = $database->getDocument(self::$collPermFixtureData['collectionId'], self::$collPermFixtureData['docId']);
            if (!$doc->isEmpty()) {
                return self::$collPermFixtureData;
            }
            self::$collPermFixtureInit = false;
        }

        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $database->deleteCollection($this->getCollSecurityCollection());
        } catch (\Throwable) {
        }

        $collection = $database->createCollection(Collection::create(id: $this->getCollSecurityCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ], documentSecurity: false));

        $database->createAttribute($collection->getId(), Attribute::string(key: 'test'));

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        $document = $database->createDocument($collection->getId(), new Document([
            '$id' => \Utopia\Database\Id::unique(),
            '$permissions' => [
                Permission::read(Role::user('random')),
                Permission::update(Role::user('random')),
                Permission::delete(Role::user('random')),
            ],
            'test' => 'lorem',
        ]));

        self::$collPermFixtureInit = true;
        self::$collPermFixtureData = [
            'collectionId' => $collection->getId(),
            'docId' => $document->getId(),
        ];

        return self::$collPermFixtureData;
    }

    /**
     * Create the relationship permission test collections with a document.
     * Combines testCollectionPermissionsRelationships + testCollectionPermissionsRelationshipsCreateWorks.
     *
     * @return array{collectionId: string, oneToOneId: string, oneToManyId: string, docId: string}
     */
    protected function initRelationshipPermissionFixture(): array
    {
        if (self::$relPermFixtureInit && self::$relPermFixtureData !== null) {
            /** @var Database $database */
            $database = $this->getDatabase();
            $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());
            $doc = $database->getDocument(self::$relPermFixtureData['collectionId'], self::$relPermFixtureData['docId']);
            if (!$doc->isEmpty()) {
                return self::$relPermFixtureData;
            }
            self::$relPermFixtureInit = false;
        }

        /** @var Database $database */
        $database = $this->getDatabase();

        foreach ([$this->getCollSecurityParentCollection(), $this->getCollSecurityOneToOneCollection(), $this->getCollSecurityOneToManyCollection()] as $col) {
            try {
                $database->deleteCollection($col);
            } catch (\Throwable) {
            }
        }

        $collection = $database->createCollection(Collection::create(id: $this->getCollSecurityParentCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ]));

        $database->createAttribute($collection->getId(), Attribute::string(key: 'test'));

        $collectionOneToOne = $database->createCollection(Collection::create(id: $this->getCollSecurityOneToOneCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ]));

        $database->createAttribute($collectionOneToOne->getId(), Attribute::string(key: 'test'));

        $database->createRelationship($collection->getId(), Relationship::oneToOne(relatedCollection: $collectionOneToOne->getId(), key: RelationshipType::OneToOne->value, onDelete: RelationshipDeleteAction::Cascade));

        $collectionOneToMany = $database->createCollection(Collection::create(id: $this->getCollSecurityOneToManyCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ]));

        $database->createAttribute($collectionOneToMany->getId(), Attribute::string(key: 'test'));

        $database->createRelationship($collection->getId(), Relationship::oneToMany(relatedCollection: $collectionOneToMany->getId(), key: RelationshipType::OneToMany->value, onDelete: RelationshipDeleteAction::Cascade));

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        $document = $database->createDocument($collection->getId(), new Document([
            '$id' => \Utopia\Database\Id::unique(),
            '$permissions' => [
                Permission::read(Role::user('random')),
                Permission::update(Role::user('random')),
                Permission::delete(Role::user('random')),
            ],
            'test' => 'lorem',
            RelationshipType::OneToOne->value => [
                '$id' => \Utopia\Database\Id::unique(),
                '$permissions' => [
                    Permission::read(Role::user('random')),
                    Permission::update(Role::user('random')),
                    Permission::delete(Role::user('random')),
                ],
                'test' => 'lorem ipsum',
            ],
            RelationshipType::OneToMany->value => [
                [
                    '$id' => \Utopia\Database\Id::unique(),
                    '$permissions' => [
                        Permission::read(Role::user('random')),
                        Permission::update(Role::user('random')),
                        Permission::delete(Role::user('random')),
                    ],
                    'test' => 'lorem ipsum',
                ], [
                    '$id' => \Utopia\Database\Id::unique(),
                    '$permissions' => [
                        Permission::read(Role::user('torsten')),
                        Permission::update(Role::user('random')),
                        Permission::delete(Role::user('random')),
                    ],
                    'test' => 'dolor',
                ],
            ],
        ]));

        self::$relPermFixtureInit = true;
        self::$relPermFixtureData = [
            'collectionId' => $collection->getId(),
            'oneToOneId' => $collectionOneToOne->getId(),
            'oneToManyId' => $collectionOneToMany->getId(),
            'docId' => $document->getId(),
        ];

        return self::$relPermFixtureData;
    }

    /**
     * Create the $this->getCollUpdateCollection() collection.
     * Replicates the setup from testCollectionUpdate in CollectionTests.
     *
     * @return array{collectionId: string}
     */
    protected function initCollectionUpdateFixture(): array
    {
        if (self::$collUpdateFixtureInit && self::$collUpdateFixtureData !== null) {
            return self::$collUpdateFixtureData;
        }

        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $database->deleteCollection($this->getCollUpdateCollection());
        } catch (\Throwable) {
        }

        $collection = $database->createCollection(Collection::create(id: $this->getCollUpdateCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ], documentSecurity: false));

        $database->updateCollection($this->getCollUpdateCollection(), new Update(permissions: [], documentSecurity: true));

        self::$collUpdateFixtureInit = true;
        self::$collUpdateFixtureData = [
            'collectionId' => $collection->getId(),
        ];

        return self::$collUpdateFixtureData;
    }

    public function testCollectionPermissionsRelationships(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = $database->createCollection(Collection::create(id: $this->getCollSecurityParentCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ]));

        $this->assertSame($this->getCollSecurityParentCollection(), $collection->getId());

        $this->assertSame('test', $database->createAttribute($collection->getId(), Attribute::string(key: 'test'))->key);

        $collectionOneToOne = $database->createCollection(Collection::create(id: $this->getCollSecurityOneToOneCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ]));

        $this->assertSame($this->getCollSecurityOneToOneCollection(), $collectionOneToOne->getId());

        $this->assertSame('test', $database->createAttribute($collectionOneToOne->getId(), Attribute::string(key: 'test'))->key);

        $this->assertSame(RelationshipType::OneToOne->value, $database->createRelationship($collection->getId(), Relationship::oneToOne(relatedCollection: $collectionOneToOne->getId(), key: RelationshipType::OneToOne->value, onDelete: RelationshipDeleteAction::Cascade))->key);

        $collectionOneToMany = $database->createCollection(Collection::create(id: $this->getCollSecurityOneToManyCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users()),
        ]));

        $this->assertSame($this->getCollSecurityOneToManyCollection(), $collectionOneToMany->getId());

        $this->assertSame('test', $database->createAttribute($collectionOneToMany->getId(), Attribute::string(key: 'test'))->key);

        $this->assertSame(RelationshipType::OneToMany->value, $database->createRelationship($collection->getId(), Relationship::oneToMany(relatedCollection: $collectionOneToMany->getId(), key: RelationshipType::OneToMany->value, onDelete: RelationshipDeleteAction::Cascade))->key);
    }

    public function testUnsetPermissions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));
        $this->assertSame('president', $database->createAttribute(__FUNCTION__, Attribute::string(key: 'president'))->key);

        $permissions = [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];

        $documents = [];

        for ($i = 0; $i < 3; $i++) {
            $documents[] = new Document([
                '$permissions' => $permissions,
                'president' => 'Donald Trump'
            ]);
        }

        $results = [];
        $count = $database->createDocuments(__FUNCTION__, $documents, onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(3, $count);

        foreach ($results as $result) {
            $this->assertEquals('Donald Trump', $result->getAttribute('president'));
            $this->assertEquals($permissions, $result->getPermissions());
        }

        /**
         * No permissions passed, Check old is preserved
         */
        $updates = new Document([
            'president' => 'George Washington'
        ]);

        $results = [];
        $modified = $database->updateDocuments(
            __FUNCTION__,
            $updates,
            onNext: function ($doc) use (&$results) {
                $results[] = $doc;
            }
        );

        $this->assertEquals(3, $modified);

        foreach ($results as $result) {
            $this->assertEquals('George Washington', $result->getAttribute('president'));
            $this->assertEquals($permissions, $result->getPermissions());
        }

        $documents = $database->find(__FUNCTION__);

        $this->assertEquals(3, count($documents));

        foreach ($documents as $document) {
            $this->assertEquals('George Washington', $document->getAttribute('president'));
            $this->assertEquals($permissions, $document->getPermissions());
        }

        /**
         * Change permissions remove delete
         */
        $permissions = [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
        ];

        $updates = new Document([
            '$permissions' => $permissions,
            'president' => 'Joe biden'
        ]);

        $results = [];
        $modified = $database->updateDocuments(
            __FUNCTION__,
            $updates,
            onNext: function ($doc) use (&$results) {
                $results[] = $doc;
            }
        );

        $this->assertEquals(3, $modified);

        foreach ($results as $result) {
            $this->assertEquals('Joe biden', $result->getAttribute('president'));
            $this->assertEquals($permissions, $result->getPermissions());
            $this->assertArrayNotHasKey('$skipPermissionsUpdate', $result);
        }

        $documents = $database->find(__FUNCTION__);

        $this->assertEquals(3, count($documents));

        foreach ($documents as $document) {
            $this->assertEquals('Joe biden', $document->getAttribute('president'));
            $this->assertEquals($permissions, $document->getPermissions());
        }

        /**
         * Unset permissions
         */
        $updates = new Document([
            '$permissions' => [],
            'president' => 'Richard Nixon'
        ]);

        $results = [];
        $modified = $database->updateDocuments(
            __FUNCTION__,
            $updates,
            onNext: function ($doc) use (&$results) {
                $results[] = $doc;
            }
        );

        $this->assertEquals(3, $modified);

        foreach ($results as $result) {
            $this->assertEquals('Richard Nixon', $result->getAttribute('president'));
            $this->assertEquals([], $result->getPermissions());
        }

        $documents = $database->find(__FUNCTION__);
        $this->assertEquals(0, count($documents));

        $this->getDatabase()->getAuthorization()->disable();
        $documents = $database->find(__FUNCTION__);
        $this->getDatabase()->getAuthorization()->reset();

        $this->assertEquals(3, count($documents));

        foreach ($documents as $document) {
            $this->assertEquals('Richard Nixon', $document->getAttribute('president'));
            $this->assertEquals([], $document->getPermissions());
            $this->assertArrayNotHasKey('$skipPermissionsUpdate', $document);
        }
    }

    public function testCreateDocumentsEmptyPermission(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: __FUNCTION__));

        /**
         * Validate the decode function does not add $permissions null entry when no permissions are provided
         */

        $document = $database->createDocument(__FUNCTION__, new Document());

        $this->assertArrayHasKey('$permissions', $document);
        $this->assertEquals([], $document->getAttribute('$permissions'));

        $documents = [];

        for ($i = 0; $i < 2; $i++) {
            $documents[] = new Document();
        }

        $results = [];
        $count = $database->createDocuments(__FUNCTION__, $documents, onNext: function ($doc) use (&$results) {
            $results[] = $doc;
        });

        $this->assertEquals(2, $count);
        foreach ($results as $result) {
            $this->assertArrayHasKey('$permissions', $result);
            $this->assertEquals([], $result->getAttribute('$permissions'));
        }
    }

    public function testReadPermissionsFailure(): void
    {
        $this->initDocumentsFixture();
        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->createDocument($this->getDocumentsCollection(), new Document([
            '$permissions' => [
                Permission::read(Role::user('1')),
                Permission::create(Role::user('1')),
                Permission::update(Role::user('1')),
                Permission::delete(Role::user('1')),
            ],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -5.55,
            'float_unsigned' => 5.55,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
        ]));

        $this->getDatabase()->getAuthorization()->cleanRoles();

        $document = $database->getDocument($document->getCollection(), $document->getId());

        $this->assertEquals(true, $document->isEmpty());

        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
    }

    public function testNoChangeUpdateDocumentWithoutPermission(): void
    {
        $this->initDocumentsFixture();

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->createDocument($this->getDocumentsCollection(), new Document([
            '$id' => Id::unique(),
            '$permissions' => [
                Permission::read(Role::any())
            ],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -123456789.12346,
            'float_unsigned' => 123456789.12346,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
        ]));

        $updatedDocument = $database->updateDocument(
            $this->getDocumentsCollection(),
            $document->getId(),
            $document
        );

        // Document should not be updated as there is no change.
        // It should also not throw any authorization exception without any permission because of no change.
        $this->assertEquals($updatedDocument->getUpdatedAt(), $document->getUpdatedAt());

        $document = $database->createDocument($this->getDocumentsCollection(), new Document([
            '$id' => Id::unique(),
            '$permissions' => [],
            'string' => 'text📝',
            'integer_signed' => -Database::MAX_INT,
            'integer_unsigned' => Database::MAX_INT,
            'bigint_signed' => -Database::MAX_BIG_INT,
            'bigint_unsigned' => Database::MAX_BIG_INT,
            'float_signed' => -123456789.12346,
            'float_unsigned' => 123456789.12346,
            'boolean' => true,
            'colors' => ['pink', 'green', 'blue'],
        ]));

        // Should throw exception, because nothing was updated, but there was no read permission
        try {
            $database->updateDocument(
                $this->getDocumentsCollection(),
                $document->getId(),
                $document
            );
        } catch (Exception $e) {
            $this->assertInstanceOf(AuthorizationException::class, $e);
        }
    }

    public function testUpdateDocumentsPermissions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $this->supportsBulkWrites()) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collection = 'testUpdateDocumentsPerms';

        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'string', size: 767, required: true)
        ]));

        // Test we can bulk update permissions we have access to
        $this->getDatabase()->getAuthorization()->skip(function () use ($collection, $database) {
            for ($i = 0; $i < 10; $i++) {
                $database->createDocument($collection, new Document([
                    '$id' => 'doc' . $i,
                    'string' => 'text📝 ' . $i,
                    '$permissions' => [
                        Permission::read(Role::any()),
                        Permission::create(Role::any()),
                        Permission::update(Role::any()),
                        Permission::delete(Role::any())
                    ],
                ]));
            }

            $database->createDocument($collection, new Document([
                '$id' => 'doc' . $i,
                'string' => 'text📝 ' . $i,
                '$permissions' => [
                    Permission::read(Role::user('user1')),
                    Permission::create(Role::user('user1')),
                    Permission::update(Role::user('user1')),
                    Permission::delete(Role::user('user1'))
                ],
            ]));
        });

        $modified = $database->updateDocuments($collection, new Document([
            '$permissions' => [
                Permission::read(Role::user('user2')),
                Permission::create(Role::user('user2')),
                Permission::update(Role::user('user2')),
                Permission::delete(Role::user('user2'))
            ],
        ]));

        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $this->getDatabase()->getAuthorization()->skip(function () use ($collection, $database) {
            return $database->find($collection);
        });

        $this->assertEquals(10, $modified);
        $this->assertEquals(11, \count($documents));

        $modifiedDocuments = array_filter($documents, function (Document $document) {
            return $document->getAttribute('$permissions') == [
                Permission::read(Role::user('user2')),
                Permission::create(Role::user('user2')),
                Permission::update(Role::user('user2')),
                Permission::delete(Role::user('user2'))
            ];
        });

        $this->assertCount(10, $modifiedDocuments);

        $unmodifiedDocuments = array_filter($documents, function (Document $document) {
            return $document->getAttribute('$permissions') == [
                Permission::read(Role::user('user1')),
                Permission::create(Role::user('user1')),
                Permission::update(Role::user('user1')),
                Permission::delete(Role::user('user1'))
            ];
        });

        $this->assertCount(1, $unmodifiedDocuments);

        $this->getDatabase()->getAuthorization()->addRole(Role::user('user2')->toString());

        // Test Bulk permission update with data
        $modified = $database->updateDocuments($collection, new Document([
            '$permissions' => [
                Permission::read(Role::user('user3')),
                Permission::create(Role::user('user3')),
                Permission::update(Role::user('user3')),
                Permission::delete(Role::user('user3'))
            ],
            'string' => 'text📝 updated',
        ]));

        $this->assertEquals(10, $modified);

        $documents = $this->getDatabase()->getAuthorization()->skip(function () use ($collection) {
            return $this->getDatabase()->find($collection);
        });

        $this->assertCount(11, $documents);

        $modifiedDocuments = array_filter($documents, function (Document $document) {
            return $document->getAttribute('$permissions') == [
                Permission::read(Role::user('user3')),
                Permission::create(Role::user('user3')),
                Permission::update(Role::user('user3')),
                Permission::delete(Role::user('user3'))
            ];
        });

        foreach ($modifiedDocuments as $document) {
            $this->assertEquals('text📝 updated', $document->getAttribute('string'));
        }
    }

    public function testCollectionPermissions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = $database->createCollection(Collection::create(id: $this->getCollSecurityCollection(), permissions: [
            Permission::create(Role::users()),
            Permission::read(Role::users()),
            Permission::update(Role::users()),
            Permission::delete(Role::users())
        ], documentSecurity: false));

        $this->assertSame($this->getCollSecurityCollection(), $collection->getId());

        $this->assertSame('test', $database->createAttribute($collection->getId(), Attribute::string(key: 'test'))->key);
    }

    public function testCollectionPermissionsCountThrowsException(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        try {
            $database->count($collectionId);
            $this->fail('Failed to throw exception');
        } catch (\Throwable $th) {
            $this->assertInstanceOf(AuthorizationException::class, $th);
        }
    }

    public function testCollectionPermissionsCountWorks(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $count = $database->count(
            $collectionId
        );

        $this->assertNotEmpty($count);
    }
    public function testCollectionPermissionsCreateThrowsException(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
        $this->expectException(AuthorizationException::class);

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createDocument($collectionId, new Document([
            '$id' => Id::unique(),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any()),
                Permission::delete(Role::any())
            ],
            'test' => 'lorem ipsum'
        ]));
    }

    public function testCollectionPermissionsCreateWorks(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->createDocument($collectionId, new Document([
            '$id' => Id::unique(),
            '$permissions' => [
                Permission::read(Role::user('random')),
                Permission::update(Role::user('random')),
                Permission::delete(Role::user('random'))
            ],
            'test' => 'lorem'
        ]));
        $this->assertSame('lorem', $document->getAttribute('test'));

        $database->deleteDocument($collectionId, $document->getId());
    }

    public function testCollectionPermissionsDeleteThrowsException(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $this->expectException(AuthorizationException::class);

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->deleteDocument(
            $collectionId,
            $docId
        );
    }

    public function testCollectionPermissionsDeleteWorks(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->assertTrue($database->deleteDocument(
            $collectionId,
            $docId
        ));
    }

    public function testCollectionPermissionsExceptions(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $this->expectException(DatabaseException::class);
        $database->createCollection(Collection::create(id: $this->getCollSecurityCollection(), permissions: [
            'i dont work'
        ]));
    }

    public function testCollectionPermissionsFindThrowsException(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $this->expectException(AuthorizationException::class);

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->find($collectionId);
    }

    public function testCollectionPermissionsFindWorks(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find($collectionId);
        $this->assertNotEmpty($documents);

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('random')->toString());

        try {
            $database->find($collectionId);
            $this->fail('Failed to throw exception');
        } catch (AuthorizationException) {
        }
    }

    public function testCollectionPermissionsGetThrowsException(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument(
            $collectionId,
            $docId,
        );
        $this->assertTrue($document->isEmpty());
    }

    public function testCollectionPermissionsGetWorks(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument(
            $collectionId,
            $docId
        );
        $this->assertFalse($document->isEmpty());
    }

    public function testCollectionPermissionsRelationshipsCountWorks(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->count(
            $collectionId
        );

        $this->assertEquals(1, $documents);

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('random')->toString());

        $documents = $database->count(
            $collectionId
        );

        $this->assertEquals(1, $documents);

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('unknown')->toString());

        $documents = $database->count(
            $collectionId
        );

        $this->assertEquals(0, $documents);
    }

    public function testCollectionPermissionsRelationshipsCreateThrowsException(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
        $this->expectException(AuthorizationException::class);

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->createDocument($collectionId, new Document([
            '$id' => Id::unique(),
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::any())
            ],
            'test' => 'lorem ipsum'
        ]));
    }

    public function testCollectionPermissionsRelationshipsDeleteThrowsException(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $this->expectException(AuthorizationException::class);

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->deleteDocument(
            $collectionId,
            $docId
        );
    }

    public function testCollectionPermissionsRelationshipsCreateWorks(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->createDocument($collectionId, new Document([
            '$id' => Id::unique(),
            '$permissions' => [
                Permission::read(Role::user('random')),
                Permission::update(Role::user('random')),
                Permission::delete(Role::user('random'))
            ],
            'test' => 'lorem',
            RelationshipType::OneToOne->value => [
                '$id' => Id::unique(),
                '$permissions' => [
                    Permission::read(Role::user('random')),
                    Permission::update(Role::user('random')),
                    Permission::delete(Role::user('random'))
                ],
                'test' => 'lorem ipsum'
            ],
            RelationshipType::OneToMany->value => [
                [
                    '$id' => Id::unique(),
                    '$permissions' => [
                        Permission::read(Role::user('random')),
                        Permission::update(Role::user('random')),
                        Permission::delete(Role::user('random'))
                    ],
                    'test' => 'lorem ipsum'
                ], [
                    '$id' => Id::unique(),
                    '$permissions' => [
                        Permission::read(Role::user('torsten')),
                        Permission::update(Role::user('random')),
                        Permission::delete(Role::user('random'))
                    ],
                    'test' => 'dolor'
                ]
            ],
        ]));
        $this->assertFalse($document->isEmpty());

        $database->deleteDocument($collectionId, $document->getId());
    }

    public function testCollectionPermissionsRelationshipsDeleteWorks(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->assertTrue($database->deleteDocument(
            $collectionId,
            $docId
        ));
    }

    public function testCollectionPermissionsRelationshipsFindWorks(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $documents = $database->find(
            $collectionId
        );

        $this->assertCount(1, $documents);
        $document = $documents[0];
        $this->assertFalse($document->getDocument(RelationshipType::OneToOne->value)->isEmpty());
        $this->assertCount(2, $document->getDocuments(RelationshipType::OneToMany->value));
        $this->assertFalse($document->isEmpty());

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('random')->toString());

        $documents = $database->find(
            $collectionId
        );

        $this->assertCount(1, $documents);
        $document = $documents[0];
        $this->assertFalse($document->getDocument(RelationshipType::OneToOne->value)->isEmpty());
        $this->assertCount(1, $document->getDocuments(RelationshipType::OneToMany->value));
        $this->assertFalse($document->isEmpty());

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('unknown')->toString());

        $documents = $database->find(
            $collectionId
        );

        $this->assertCount(0, $documents);
    }

    public function testCollectionPermissionsRelationshipsGetThrowsException(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument(
            $collectionId,
            $docId,
        );
        $this->assertTrue($document->isEmpty());
    }

    public function testCollectionPermissionsRelationshipsGetWorks(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument(
            $collectionId,
            $docId
        );

        $this->assertFalse($document->getDocument(RelationshipType::OneToOne->value)->isEmpty());
        $this->assertCount(2, $document->getDocuments(RelationshipType::OneToMany->value));
        $this->assertFalse($document->isEmpty());

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('random')->toString());

        $document = $database->getDocument(
            $collectionId,
            $docId
        );

        $this->assertFalse($document->getDocument(RelationshipType::OneToOne->value)->isEmpty());
        $this->assertCount(1, $document->getDocuments(RelationshipType::OneToMany->value));
        $this->assertFalse($document->isEmpty());
    }

    public function testCollectionPermissionsRelationshipsUpdateThrowsException(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());
        $document = $database->getDocument($collectionId, $docId);

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());

        $test = $document->getAttribute('test');
        $this->assertIsString($test);
        $this->expectException(AuthorizationException::class);
        $database->updateDocument(
            $collectionId,
            $docId,
            $document->setAttribute('test', $test.'new_value')
        );
    }

    public function testCollectionPermissionsRelationshipsUpdateWorks(): void
    {
        if (! ($this->getDatabase()->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $data = $this->initRelationshipPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument($collectionId, $docId);

        $updated = $database->updateDocument(
            $collectionId,
            $docId,
            $document
        );
        $this->assertFalse($updated->isEmpty());

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('random')->toString());

        $updated = $database->updateDocument(
            $collectionId,
            $docId,
            $document->setAttribute('test', 'ipsum')
        );
        $this->assertSame('ipsum', $updated->getAttribute('test'));
    }

    public function testCollectionPermissionsUpdateThrowsException(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        /** @var Database $database */
        $database = $this->getDatabase();

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());
        $document = $database->getDocument($collectionId, $docId);

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
        $this->expectException(AuthorizationException::class);

        $database->updateDocument(
            $collectionId,
            $docId,
            $document->setAttribute('test', 'changed_value')
        );
    }

    public function testCollectionPermissionsUpdateWorks(): void
    {
        $data = $this->initCollectionPermissionFixture();
        $collectionId = $data['collectionId'];
        $docId = $data['docId'];

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::users()->toString());

        /** @var Database $database */
        $database = $this->getDatabase();

        $document = $database->getDocument($collectionId, $docId);

        $updated = $database->updateDocument(
            $collectionId,
            $docId,
            $document->setAttribute('test', 'ipsum')
        );
        $this->assertSame('ipsum', $updated->getAttribute('test'));
    }
    public function testCollectionUpdatePermissionsThrowException(): void
    {
        $data = $this->initCollectionUpdateFixture();
        $collectionId = $data['collectionId'];
        $this->expectException(DatabaseException::class);

        /** @var Database $database */
        $database = $this->getDatabase();

        $database->updateCollection($collectionId, new Update(permissions: [
            'i dont work'
        ], documentSecurity: false));
    }

    public function testWritePermissions(): void
    {
        $this->getDatabase()->getAuthorization()->addRole(Role::any()->toString());
        $database = $this->getDatabase();

        $database->createCollection(Collection::create(id: 'animals', permissions: [
            Permission::create(Role::any()),
        ]));

        $database->createAttribute('animals', Attribute::string(key: 'type', size: 128, required: true));

        $dog = $database->createDocument('animals', new Document([
            '$id' => 'dog',
            '$permissions' => [
                Permission::delete(Role::any()),
            ],
            'type' => 'Dog'
        ]));

        $cat = $database->createDocument('animals', new Document([
            '$id' => 'cat',
            '$permissions' => [
                Permission::update(Role::any()),
            ],
            'type' => 'Cat'
        ]));

        // No read permissions:

        $docs = $database->find('animals');
        $this->assertCount(0, $docs);

        $doc = $database->getDocument('animals', 'dog');
        $this->assertTrue($doc->isEmpty());

        $doc = $database->getDocument('animals', 'cat');
        $this->assertTrue($doc->isEmpty());

        // Cannot delete with update permission:
        $didFail = false;

        try {
            $database->deleteDocument('animals', 'cat');
        } catch (AuthorizationException) {
            $didFail = true;
        }

        $this->assertTrue($didFail);

        // Cannot update with delete permission:
        $didFail = false;

        try {
            $newDog = $dog->setAttribute('type', 'newDog');
            $database->updateDocument('animals', 'dog', $newDog);
        } catch (AuthorizationException) {
            $didFail = true;
        }

        $this->assertTrue($didFail);

        // Can delete:
        $database->deleteDocument('animals', 'dog');

        // Can update:
        $newCat = $cat->setAttribute('type', 'newCat');
        $database->updateDocument('animals', 'cat', $newCat);

        $docs = $this->getDatabase()->getAuthorization()->skip(fn () => $database->find('animals'));
        $this->assertCount(1, $docs);
        $this->assertEquals('cat', $docs[0]['$id']);
        $this->assertEquals('newCat', $docs[0]['type']);
    }

    public function testCreateRelationDocumentWithoutUpdatePermission(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (!($database->getAdapter()->hasFeature(Feature\Relationships::class))) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->getDatabase()->getAuthorization()->cleanRoles();
        $this->getDatabase()->getAuthorization()->addRole(Role::user('a')->toString());

        $database->createCollection(Collection::create(id: 'parentRelationTest', permissions: [
            Permission::read(Role::user('a')),
            Permission::create(Role::user('a')),
            Permission::update(Role::user('a')),
            Permission::delete(Role::user('a'))
        ]));
        $database->createCollection(Collection::create(id: 'childRelationTest', permissions: [
            Permission::create(Role::user('a')),
            Permission::read(Role::user('a')),
        ]));
        $database->createAttribute('parentRelationTest', Attribute::string(key: 'name'));
        $database->createAttribute('childRelationTest', Attribute::string(key: 'name'));

        $database->createRelationship('parentRelationTest', Relationship::oneToMany(relatedCollection: 'childRelationTest', key: 'children'));

        // Create document with relationship with nested data
        $parent = $database->createDocument('parentRelationTest', new Document([
            '$id' => 'parent1',
            'name' => 'Parent 1',
            'children' => [
                [
                    '$id' => 'child1',
                    'name' => 'Child 1',
                ],
            ],
        ]));
        $children = $parent->getDocuments('children');
        $this->assertNotEmpty($children);
        $this->assertEquals('child1', $children[0]->getId());
        $parent->setAttribute('children', [
            [
                '$id' => 'child2',
            ],
        ]);

        // Replacing child1 unlinks it, which writes child1's parent key: that needs update permission on child1
        try {
            $database->updateDocument('parentRelationTest', 'parent1', $parent);
            $this->fail('Unlinking a child the caller cannot update must be refused');
        } catch (AuthorizationException) {
        }

        $children = $database->getDocument('parentRelationTest', 'parent1')->getDocuments('children');
        $this->assertSame(['child1'], \array_map(fn (Document $child) => $child->getId(), $children));

        // Adding a child without removing one only creates it, which the collection's create permission allows
        $parent->setAttribute('children', ['child1', ['$id' => 'child2']]);
        $updatedParent = $database->updateDocument('parentRelationTest', 'parent1', $parent);

        $updatedChildren = \array_map(fn (Document $child) => $child->getId(), $updatedParent->getDocuments('children'));
        \sort($updatedChildren);
        $this->assertSame(['child1', 'child2'], $updatedChildren);

        $database->deleteCollection('parentRelationTest');
        $database->deleteCollection('childRelationTest');
    }

    public function testNestedRelatedDocumentsFollowTheLinkRule(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        if (! $database->getAdapter()->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $authorization = $database->getAuthorization();
        $session = [Role::any()->toString(), Role::users()->toString(), Role::user('linker')->toString()];
        /** @var array<string, array{bool, list<string>, string|Document, ?string}> $scenarios */
        $scenarios = [
            'by ID without update' => [false, [Permission::read(Role::users())], 'stored', "No permissions provided for action 'update'"],
            'by ID, hidden by document security' => [true, [Permission::create(Role::users())], 'stored', "No permissions provided for action 'read'"],
            'as a document, hidden by document security' => [true, [Permission::create(Role::users())], new Document(['$id' => 'stored', 'name' => 'Changed']), "No permissions provided for action 'update'"],
            'by ID with update' => [false, [Permission::read(Role::users()), Permission::update(Role::users())], 'stored', null],
        ];

        foreach ([RelationshipType::OneToOne, RelationshipType::OneToMany, RelationshipType::ManyToOne, RelationshipType::ManyToMany] as $type) {
            foreach ($scenarios as $scenario => [$documentSecurity, $permissions, $related, $refusal]) {
                // A many-to-one link by ID is only the key on the parent, so it needs read on the related document.
                if ($type === RelationshipType::ManyToOne && $related === 'stored' && $refusal === "No permissions provided for action 'update'") {
                    $refusal = null;
                }
                $parents = 'link_rule_parents_'.\uniqid();
                $relatedCollection = 'link_rule_related_'.\uniqid();
                $label = $type->value.', '.$scenario;

                $authorization->skip(function () use ($database, $type, $parents, $relatedCollection, $documentSecurity, $permissions): void {
                    $database->createCollection(Collection::create(id: $parents, attributes: [Attribute::string(key: 'name', size: 64)], permissions: [Permission::create(Role::any()), Permission::read(Role::any())], documentSecurity: false));
                    $database->createCollection(Collection::create(id: $relatedCollection, attributes: [Attribute::string(key: 'name', size: 64)], permissions: $permissions, documentSecurity: $documentSecurity));
                    $database->createRelationship($parents, match ($type) {
                        RelationshipType::OneToOne => Relationship::oneToOne($relatedCollection, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                        RelationshipType::OneToMany => Relationship::oneToMany($relatedCollection, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                        RelationshipType::ManyToOne => Relationship::manyToOne($relatedCollection, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                        RelationshipType::ManyToMany => Relationship::manyToMany($relatedCollection, 'related', twoWay: true, twoWayKey: 'back', onDelete: RelationshipDeleteAction::SetNull),
                    });
                    $database->createDocument($relatedCollection, new Document(['$id' => 'stored', 'name' => 'Stored', '$permissions' => []]));
                });

                $value = $related instanceof Document ? clone $related : $related;
                $parent = new Document([
                    '$id' => 'parent',
                    '$permissions' => [Permission::read(Role::any())],
                    'related' => \in_array($type, [RelationshipType::OneToMany, RelationshipType::ManyToMany], true) ? [$value] : $value,
                ]);
                $refused = static function (callable $write) use ($authorization, $session): ?string {
                    try {
                        $authorization->withRoles($session, $write);
                    } catch (AuthorizationException $error) {
                        return $error->getMessage();
                    }

                    return null;
                };

                try {
                    $this->assertSame($refusal, $refused(fn () => $database->authorizeCreate($parents, $parent)), $label.': the pre-check');
                    $this->assertSame($refusal, $refused(fn () => $database->withTransaction(fn () => $database->createDocuments($parents, [$parent]))), $label.': the create');

                    $stored = $authorization->skip(fn () => $database->getDocument($relatedCollection, 'stored'));
                    $back = $stored->getAttribute('back');
                    $backIds = \array_map(static fn (mixed $item): string => $item instanceof Document ? $item->getId() : (\is_string($item) ? $item : ''), \is_array($back) ? $back : ($back === null ? [] : [$back]));
                    if ($refusal !== null) {
                        $this->assertTrue($authorization->skip(fn () => $database->getDocument($parents, 'parent'))->isEmpty(), $label.': a refused create writes no parent');
                        $this->assertSame('Stored', $stored->getAttribute('name'), $label);
                        $this->assertSame([], $backIds, $label.': a refused create leaves no link');
                    } else {
                        $this->assertSame(['parent'], $backIds, $label);
                    }
                } finally {
                    $authorization->skip(function () use ($database, $parents, $relatedCollection): void {
                        $database->deleteCollection($parents);
                        $database->deleteCollection($relatedCollection);
                    });
                }
            }
        }
    }

    public function testDocumentPermissionRolesAreMatchedExactly(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $authorization = $database->getAuthorization();
        $collection = 'perm_exact_'.uniqid();

        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
        ]));
        $database->createAttribute($collection, Attribute::integer(key: 'amount', required: true));

        $authorization->skip(function () use ($database, $collection): void {
            $database->createDocument($collection, new Document([
                '$id' => 'alice0',
                '$permissions' => [Permission::read(Role::user('alice0'))],
                'amount' => 10,
            ]));
            $database->createDocument($collection, new Document([
                '$id' => 'alice9',
                '$permissions' => [Permission::read(Role::user('alice9'))],
                'amount' => 20,
            ]));
            $database->createDocument($collection, new Document([
                '$id' => 'mass',
                '$permissions' => [Permission::read(Role::user('a3f9c1e0b2d4a6f8c1e0'))],
                'amount' => 30,
            ]));
            $database->createDocument($collection, new Document([
                '$id' => 'literal',
                '$permissions' => [Permission::read(Role::user('alice.'))],
                'amount' => 40,
            ]));
        });

        $authorization->cleanRoles();
        $authorization->addRole(Role::user('alice.')->toString());

        $this->assertSame(['literal'], $this->documentIds($database->find($collection)));
        $this->assertSame(1, $database->count($collection));
        $this->assertSame(40, (int) $database->sum($collection, 'amount'));
        $this->assertTrue($database->getDocument($collection, 'alice0')->isEmpty());
        $this->assertSame('literal', $database->getDocument($collection, 'literal')->getId());

        $authorization->cleanRoles();
        $authorization->addRole(Role::user('a'.\str_repeat('.', 19))->toString());

        $this->assertSame([], $this->documentIds($database->find($collection)));
        $this->assertSame(0, $database->count($collection));
        $this->assertSame(0, (int) $database->sum($collection, 'amount'));
        $this->assertTrue($database->getDocument($collection, 'mass')->isEmpty());

        $authorization->cleanRoles();
        $authorization->addRole(Role::user('alice0')->toString());

        $this->assertSame(['alice0'], $this->documentIds($database->find($collection)));
        $this->assertSame(1, $database->count($collection));
        $this->assertSame(10, (int) $database->sum($collection, 'amount'));
        $this->assertSame('alice0', $database->getDocument($collection, 'alice0')->getId());

        $database->deleteCollection($collection);
    }

    /**
     * @param array<Document> $documents
     * @return list<string>
     */
    private function documentIds(array $documents): array
    {
        return \array_values(\array_map(
            static fn (Document $document): string => $document->getId(),
            $documents,
        ));
    }

    public function testNoRolesReadsNoDocumentOfADocumentSecurityCollection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $authorization = $database->getAuthorization();
        $collection = 'perm_no_roles_'.uniqid();

        $database->createCollection(Collection::create(id: $collection, permissions: [
            Permission::create(Role::any()),
        ], documentSecurity: true));
        $database->createAttribute($collection, Attribute::integer(key: 'amount', required: true));

        $authorization->skip(function () use ($database, $collection): void {
            $database->createDocument($collection, new Document([
                '$id' => 'public',
                '$permissions' => [Permission::read(Role::any())],
                'amount' => 10,
            ]));
            $database->createDocument($collection, new Document([
                '$id' => 'private',
                '$permissions' => [Permission::read(Role::user('owner'))],
                'amount' => 20,
            ]));
        });

        $roles = $authorization->getRoles();
        $authorization->cleanRoles();

        try {
            $found = $database->find($collection);
            $count = $database->count($collection);
            $public = $database->getDocument($collection, 'public');
        } finally {
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }
        }

        $this->assertSame([], $this->documentIds($found));
        $this->assertSame(0, $count);
        $this->assertTrue($public->isEmpty());

        $database->deleteCollection($collection);
    }

    public function testDocumentSecurityReadsWorkUnderADigitLeadingDatabaseAndNamespace(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $authorization = $database->getAuthorization();
        $roles = $authorization->getRoles();
        $namespace = $database->getNamespace();
        $schema = $database->getDatabase();
        $digitLeadingDatabase = '1db_'.static::getTestToken();

        if ($database->exists($digitLeadingDatabase)) {
            $database->delete($digitLeadingDatabase);
        }

        $authorization->cleanRoles();
        $authorization->addRole(Role::any()->toString());

        try {
            $database
                ->setDatabase($digitLeadingDatabase)
                ->setNamespace('1ns'.uniqid())
                ->create();

            $collection = 'perm_digit_leading';
            $database->createCollection(Collection::create(id: $collection, permissions: [
                Permission::create(Role::any()),
            ], documentSecurity: true));
            $database->createAttribute($collection, Attribute::string(key: 'title', size: 64));

            $database->createDocument($collection, new Document([
                '$id' => 'public',
                '$permissions' => [Permission::read(Role::any())],
                'title' => 'Readable',
            ]));
            $database->createDocument($collection, new Document([
                '$id' => 'private',
                '$permissions' => [Permission::read(Role::user('owner'))],
                'title' => 'Hidden',
            ]));

            $this->assertSame(['public'], $this->documentIds($database->find($collection)));
            $this->assertSame(1, $database->count($collection));
            $this->assertSame('public', $database->getDocument($collection, 'public')->getId());
            $this->assertTrue($database->getDocument($collection, 'private')->isEmpty());

            $database->delete($digitLeadingDatabase);
        } finally {
            $database
                ->setNamespace($namespace)
                ->setDatabase($schema);
            $authorization->cleanRoles();
            foreach ($roles as $role) {
                $authorization->addRole($role);
            }
        }
    }
}
