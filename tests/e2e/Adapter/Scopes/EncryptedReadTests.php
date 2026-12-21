<?php

namespace Tests\E2E\Adapter\Scopes;

use RuntimeException;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\IntegerWidth;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Database\Validator\Query\Aggregate;

/**
 * Reads of attributes with the `encrypt` filter, under a filter that binds each value to the document it is stored
 * in, as authenticated data does: its decode fails without the `$id` the value was written under.
 */
trait EncryptedReadTests
{
    /**
     * Stands in for encryption bound to the document: the value carries the `$id`, collection and attribute it is
     * written under, and its decode refuses a value read under any other, or with no `$id`.
     */
    private function bindEncryptFilter(): void
    {
        Database::addFilter(
            'encrypt',
            static function (mixed $value, Document $document, Database $database, string $attribute = '', string $collection = ''): string {
                $id = $document->getId();
                if ($id === '') {
                    throw new RuntimeException('Cannot encrypt '.$attribute.' without the document $id');
                }

                return 'enc|'.$id.'|'.$collection.'|'.$attribute.'|'.(\is_scalar($value) ? (string) $value : '');
            },
            static function (mixed $value, Document $document, Database $database, string $attribute = '', string $collection = ''): string {
                $id = $document->getId();
                if ($id === '') {
                    throw new RuntimeException('Cannot decrypt '.$attribute.' without the document $id');
                }

                $prefix = 'enc|'.$id.'|'.$collection.'|'.$attribute.'|';
                $stored = \is_scalar($value) ? (string) $value : '';
                if (! \str_starts_with($stored, $prefix)) {
                    throw new RuntimeException('Cannot decrypt '.$attribute.': bound to another document');
                }

                return \substr($stored, \strlen($prefix));
            },
        );
    }

    /**
     * Creates a collection of three documents, each with an encrypted `secret`, a plain `label` shared by the
     * first two, and a `position`.
     */
    private function createEncryptedCollection(Database $database, string $collection): void
    {
        $this->bindEncryptFilter();

        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'secret', size: 255, filters: ['encrypt']),
            Attribute::string(key: 'label', size: 64),
            Attribute::string(key: 'owner', size: 64),
            Attribute::integer(key: 'position', width: IntegerWidth::Bits64),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
        ], documentSecurity: false));

        foreach (['a' => 'shared', 'b' => 'shared', 'c' => 'alone'] as $id => $label) {
            $database->createDocument($collection, new Document([
                '$id' => $collection.'_'.$id,
                'secret' => 'secret-'.$id,
                'label' => $label,
                'owner' => $collection.'_'.$id,
                'position' => \ord($id),
            ]));
        }
    }

    public function testAggregateRefusesEncryptedAttributeExceptCount(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encAgg'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        foreach ([
            Query::min('secret'),
            Query::max('secret'),
            Query::sum('secret'),
            Query::avg('secret'),
            Query::countDistinct('secret'),
        ] as $query) {
            try {
                $database->aggregate($collection, [$query]);
                $this->fail($query->getMethod()->value.' aggregated an encrypted attribute');
            } catch (QueryException $e) {
                $this->assertStringContainsString('Cannot aggregate encrypted attribute: secret', $e->getMessage());
            }
        }

        try {
            $database->aggregate($collection, [
                Query::join($collection, 'j', [Query::on('owner', '$id')]),
                Query::max('j.secret'),
            ]);
            $this->fail('max aggregated an encrypted joined attribute');
        } catch (QueryException $e) {
            $this->assertStringContainsString('Cannot aggregate encrypted attribute: j.secret', $e->getMessage());
        }

        $rows = $database->aggregate($collection, [Query::count('secret', 'secrets')]);
        $this->assertSame(3, $rows[0]['secrets']);
    }

    public function testAggregateDecodesEncryptedGroupsWithTheirId(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encGrp'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        $rows = $database->aggregate($collection, [
            Query::count('*', 'total'),
            Query::groupBy(['secret']),
        ]);

        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_column($rows, 'secret'));
        foreach ($rows as $row) {
            $this->assertEqualsCanonicalizing(['secret', 'total'], \array_keys($row));
            $this->assertSame(1, $row['total']);
        }

        $rows = $database->aggregate($collection, [
            Query::join($collection, 'j', [Query::on('owner', '$id')]),
            Query::count('*', 'total'),
            Query::groupBy(['label', 'j.secret']),
        ]);

        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_column($rows, 'j.secret'));
        foreach ($rows as $row) {
            $this->assertEqualsCanonicalizing(['label', 'j.secret', 'total'], \array_keys($row));
        }
    }

    public function testAggregateAliasCannotTakeAHiddenIdName(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encAlias'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        foreach (['__id', '__id_j'] as $alias) {
            try {
                $database->aggregate($collection, [Query::count('*', $alias), Query::groupBy(['secret'])]);
                $this->fail('An aggregate took the hidden id name '.$alias);
            } catch (QueryException $e) {
                $this->assertStringContainsString('Aggregate alias "'.$alias.'" is reserved', $e->getMessage());
            }
        }

        $rows = $database->aggregate($collection, [Query::count('*', '__identity'), Query::groupBy(['label'])]);
        $this->assertCount(2, $rows);
    }

    public function testDistinctDecodesEncryptedSelectionsWithTheirId(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encDst'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        $rows = $database->find($collection, [
            Query::distinct(),
            Query::select(['label', 'secret']),
            Query::orderAsc('label'),
        ]);

        $this->assertCount(3, $rows);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('secret'), $rows));
        foreach ($rows as $row) {
            $this->assertEqualsCanonicalizing(['$collection', 'label', 'secret'], \array_keys($row->getArrayCopy()));
        }

        $rows = $database->find($collection, [
            Query::distinct(),
            Query::select(['$id', 'secret']),
        ]);

        $this->assertCount(3, $rows);
        foreach ($rows as $row) {
            $this->assertSame('secret-'.\substr($row->getId(), -1), $row->getAttribute('secret'));
        }

        $rows = $database->find($collection, [
            Query::join($collection, 'j', [Query::on('owner', '$id')]),
            Query::distinct(),
            Query::select(['label', 'j.secret']),
        ]);

        $this->assertCount(3, $rows);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('j.secret'), $rows));
        foreach ($rows as $row) {
            $this->assertEqualsCanonicalizing(['$collection', 'label', 'j.secret'], \array_keys($row->getArrayCopy()));
        }
    }

    /**
     * A join alias may hold a hyphen and be 63 characters long: the hidden `$id` an encrypted group or
     * selection of that join decodes with is named apart from the alias, so it stays a valid aggregate alias.
     */
    public function testEncryptedGroupsAndSelectionsDecodeUnderAnyJoinAlias(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encJal'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        foreach (['note-items', \str_repeat('n', 63)] as $alias) {
            $rows = $database->aggregate($collection, [
                Query::join($collection, $alias, [Query::on('owner', '$id')]),
                Query::count('*', 'total'),
                Query::groupBy(['label', $alias.'.secret']),
            ]);

            $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_column($rows, $alias.'.secret'), $alias);
            foreach ($rows as $row) {
                $this->assertEqualsCanonicalizing(['label', $alias.'.secret', 'total'], \array_keys($row), $alias);
            }

            $rows = $database->find($collection, [
                Query::join($collection, $alias, [Query::on('owner', '$id')]),
                Query::distinct(),
                Query::select(['label', $alias.'.secret']),
            ]);

            $this->assertCount(3, $rows, $alias);
            $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute($alias.'.secret'), $rows), $alias);
        }
    }

    /**
     * A distinct read of an encrypted attribute is grouped to carry each row's `$id`, and its rows still name their
     * collection, so one can page the read as its cursor.
     */
    public function testADistinctEncryptedRowPagesTheReadAsItsCursor(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encCur'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        // As a distinct read of plain attributes names it
        $plain = $database->find($collection, [Query::distinct(), Query::select(['label']), Query::limit(1)]);
        $this->assertSame($collection, $plain[0]->getCollection());

        $queries = [Query::distinct(), Query::select(['$id', 'secret']), Query::orderAsc('$id'), Query::orderAsc('secret')];
        $first = $database->find($collection, [...$queries, Query::limit(1)]);

        $this->assertCount(1, $first);
        $this->assertSame($collection, $first[0]->getCollection());

        $rest = $database->find($collection, [...$queries, Query::cursorAfter($first[0])]);

        $this->assertSame([$collection.'_b', $collection.'_c'], \array_map(static fn (Document $row): string => $row->getId(), $rest));
        $this->assertSame(['secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('secret'), $rest));
    }

    /**
     * A distinct read grouped for its encrypted selection still populates a related document it selects a path of,
     * as a distinct read of plain attributes does.
     */
    public function testADistinctEncryptedReadPopulatesTheRelatedDocumentItSelects(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations) || ! $adapter->hasFeature(Feature\Relationships::class) || ! $adapter->supports(Capability::DefinedAttributes)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->bindEncryptFilter();
        $profiles = 'encRelP'.\substr(\uniqid(), -6);
        $users = 'encRelU'.\substr(\uniqid(), -6);
        $permissions = [Permission::read(Role::any()), Permission::create(Role::any()), Permission::update(Role::any())];
        $database->createCollection(Collection::create(id: $profiles, attributes: [
            Attribute::string(key: 'name', size: 64),
        ], permissions: $permissions, documentSecurity: false));
        $database->createCollection(Collection::create(id: $users, attributes: [
            Attribute::string(key: 'secret', size: 255, filters: ['encrypt']),
        ], permissions: $permissions, documentSecurity: false));
        $database->createRelationship($users, Relationship::oneToOne($profiles, key: 'profile', twoWayKey: 'user'));

        foreach (['a', 'b'] as $id) {
            $database->createDocument($profiles, new Document(['$id' => 'p'.$id, 'name' => 'name-'.$id]));
            $database->createDocument($users, new Document(['$id' => 'u'.$id, 'secret' => 'secret-'.$id, 'profile' => 'p'.$id]));
        }

        $rows = $database->find($users, [Query::distinct(), Query::select(['secret', 'profile.name'])]);

        $this->assertCount(2, $rows);
        foreach ($rows as $row) {
            $secret = $row->getAttribute('secret');
            $this->assertIsString($secret);
            $id = \substr($secret, -1);
            $this->assertSame('secret-'.$id, $secret);
            $profile = $row->getAttribute('profile');
            $this->assertInstanceOf(Document::class, $profile);
            $this->assertSame('name-'.$id, $profile->getAttribute('name'));
        }
    }

    /**
     * A wildcard selects the `$id` of every collection the read covers, so a distinct read with one decodes its
     * encrypted values without grouping; one that still needs grouping cannot group by a wildcard, and says so.
     */
    public function testADistinctEncryptedReadWithAWildcardDecodesWithTheIdsItSelects(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encWild'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        $rows = $database->find($collection, [Query::distinct(), Query::select(['*', 'secret'])]);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('secret'), $rows));

        $rows = $database->find($collection, [
            Query::join($collection, 'j', [Query::on('owner', '$id')]),
            Query::distinct(),
            Query::select(['*', 'j.secret']),
        ]);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('j.secret'), $rows));

        try {
            $database->find($collection, [
                Query::join($collection, 'j', [Query::on('owner', '$id')]),
                Query::distinct(),
                Query::select(['secret', 'j.*']),
            ]);
            $this->fail('A distinct read was grouped by a wildcard');
        } catch (QueryException $e) {
            $this->assertStringContainsString('wildcard', $e->getMessage());
        }
    }

    /**
     * An attribute may be named as a hidden `$id` column: a grouped or distinct read of it with an encrypted value
     * would decode with the attribute's value as the `$id`, so it is refused.
     */
    public function testAnAttributeNamedAsAHiddenIdIsRefusedNextToAnEncryptedGroup(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->bindEncryptFilter();
        $collection = 'encHid'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'secret', size: 255, filters: ['encrypt']),
            Attribute::string(key: Aggregate::HIDDEN_ID, size: 64),
        ], permissions: [Permission::read(Role::any()), Permission::create(Role::any())], documentSecurity: false));
        foreach (['a', 'b'] as $id) {
            $database->createDocument($collection, new Document(['$id' => $collection.'_'.$id, 'secret' => 'secret-'.$id, Aggregate::HIDDEN_ID => 'group-'.$id]));
        }

        foreach ([
            'aggregate' => fn () => $database->aggregate($collection, [Query::count('*', 'total'), Query::groupBy([Aggregate::HIDDEN_ID, 'secret'])]),
            'distinct' => fn () => $database->find($collection, [Query::distinct(), Query::select([Aggregate::HIDDEN_ID, 'secret'])]),
        ] as $read => $run) {
            try {
                $run();
                $this->fail('The '.$read.' read decoded with an attribute named as the hidden $id');
            } catch (QueryException $e) {
                $this->assertStringContainsString('hidden', $e->getMessage(), $read);
            }
        }

        // Without an encrypted value there is no hidden $id to collide with
        $this->assertCount(2, $database->aggregate($collection, [Query::count('*', 'total'), Query::groupBy([Aggregate::HIDDEN_ID])]));
    }

    public function testJoinDecodesSelectedEncryptedAttributeWithTheJoinedId(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encJoin'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        $rows = $database->find($collection, [
            Query::join($collection, 'j', [Query::on('owner', '$id')]),
            Query::select(['label', 'j.secret']),
            Query::orderAsc('position'),
        ]);

        $this->assertSame(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('j.secret'), $rows));
        foreach ($rows as $row) {
            $this->assertFalse($row->offsetExists('j.$id'));
        }
    }

    public function testRenameReencodesEncryptedAttributesUnderTheNewId(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();

        $collection = 'encRen'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        $database->updateDocument($collection, $collection.'_a', new Document(['$id' => $collection.'_renamed', 'label' => 'moved']));

        $renamed = $database->getDocument($collection, $collection.'_renamed');
        $this->assertSame('secret-a', $renamed->getAttribute('secret'));
        $this->assertSame('moved', $renamed->getAttribute('label'));
        $this->assertTrue($database->getDocument($collection, $collection.'_a')->isEmpty());
    }
}
