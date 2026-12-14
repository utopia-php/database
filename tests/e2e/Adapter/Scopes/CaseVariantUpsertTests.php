<?php

namespace Tests\E2E\Adapter\Scopes;

use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Document;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;

/**
 * Where an adapter reads a case variant of a stored id as that document (MariaDB and MySQL through the default
 * collation, Postgres through utf8_ci_ai, SQLite through its collation), an upsert through the variant is an
 * update of the stored document, never a create that overwrites it. Adapters that keep the variant a separate
 * id skip the test.
 */
trait CaseVariantUpsertTests
{
    public function testCaseVariantUpsertIsAuthorizedAsAnUpdate(): void
    {
        $database = $this->getDatabase();
        if (! $database->getAdapter()->hasFeature(Feature\Upserts::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }
        $auth = $database->getAuthorization();

        $database->createCollection(Collection::create(id: 'caseVariantUpsert', permissions: [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
        ], documentSecurity: true));
        $database->createAttribute('caseVariantUpsert', Attribute::string('name', 64));

        $database->createDocument('caseVariantUpsert', new Document([
            '$id' => 'abc',
            '$permissions' => [
                Permission::read(Role::any()),
                Permission::update(Role::user('owner')),
            ],
            'name' => 'original',
        ]));

        if ($database->getDocument('caseVariantUpsert', 'ABC')->isEmpty()) {
            $database->deleteCollection('caseVariantUpsert');
            $this->expectNotToPerformAssertions();

            return;
        }
        if ($database->find('caseVariantUpsert', [Query::equal('$id', ['ABC'])]) === []) {
            $database->deleteCollection('caseVariantUpsert');
            $this->markTestSkipped('This adapter reads `ABC` as `abc` by id but not through find(), which the upsert lookup relies on');
        }

        try {
            $auth->cleanRoles();
            $auth->addRole(Role::any()->toString());
            $auth->addRole(Role::user('intruder')->toString());

            $variant = new Document([
                '$id' => 'ABC',
                '$permissions' => [
                    Permission::read(Role::user('intruder')),
                    Permission::update(Role::user('intruder')),
                ],
                'name' => 'overwritten',
            ]);
            // An unchanged copy of the stored document, requested by its exact id, must not hide the variant
            $unchanged = new Document(['$id' => 'abc', 'name' => 'original']);

            foreach ([[$unchanged, $variant], [$variant]] as $batch) {
                try {
                    $database->upsertDocuments('caseVariantUpsert', $batch);
                    $this->fail('A case-variant upsert must be authorized as an update of the stored document');
                } catch (AuthorizationException) {
                }
            }

            $auth->cleanRoles();
            $auth->addRole(Role::any()->toString());
            $auth->addRole(Role::user('owner')->toString());

            $upserted = [];
            $database->upsertDocuments('caseVariantUpsert', [new Document([
                '$id' => 'ABC',
                'name' => 'renamed',
            ])], onNext: function (Document $document) use (&$upserted): void {
                $upserted[] = $document->getId();
            });
            $this->assertSame(['abc'], $upserted, 'The update must keep the stored id');
        } finally {
            $auth->cleanRoles();
            $auth->addRole(Role::any()->toString());
        }

        $stored = $database->getDocument('caseVariantUpsert', 'abc');
        $this->assertSame('renamed', $stored->getAttribute('name'));
        $this->assertContains(Permission::update(Role::user('owner')), $stored->getPermissions());
        $this->assertCount(1, $database->find('caseVariantUpsert'));

        $database->deleteCollection('caseVariantUpsert');
    }
}
