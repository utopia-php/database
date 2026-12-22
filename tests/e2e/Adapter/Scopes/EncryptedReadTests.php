<?php

namespace Tests\E2E\Adapter\Scopes;

use RuntimeException;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\IntegerWidth;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;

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

    /**
     * Creates a collection with an encrypted `code` the collection read does not declare, so a bare `code` is the
     * join's that reads it.
     */
    private function createEncryptedCodes(Database $database, string $collection): void
    {
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::string(key: 'code', size: 255, filters: ['encrypt']),
            Attribute::string(key: 'owner', size: 64),
        ], permissions: [Permission::read(Role::any()), Permission::create(Role::any())], documentSecurity: false));
    }

    /**
     * An encrypted value is stored with a random IV, so equal values are stored apart and a group of one is a group
     * of its document: a group by an encrypted attribute is refused, as an aggregate of one is.
     */
    public function testGroupByRefusesAnEncryptedAttribute(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encGrp'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        $codes = 'encCod'.\substr(\uniqid(), -6);
        $this->createEncryptedCodes($database, $codes);

        foreach ([
            'secret' => [Query::groupBy(['secret'])],
            'j.secret' => [Query::join($collection, 'j', [Query::on('owner', '$id')]), Query::groupBy(['label', 'j.secret'])],
            'code' => [Query::join($codes, 'c', [Query::on('owner', 'owner')]), Query::groupBy(['code'])],
        ] as $attribute => $queries) {
            try {
                $database->aggregate($collection, [Query::count('*', 'total'), ...$queries]);
                $this->fail('Grouped by encrypted attribute '.$attribute);
            } catch (QueryException $e) {
                $this->assertStringContainsString('Cannot group by encrypted attribute: '.$attribute, $e->getMessage());
            }
        }

        $rows = $database->aggregate($collection, [Query::count('secret', 'secrets'), Query::groupBy(['label'])]);
        $this->assertEqualsCanonicalizing([1, 2], \array_column($rows, 'secrets'));
    }

    /**
     * A distinct read compares stored values, and equal encrypted values are stored apart: a distinct read naming
     * an encrypted attribute is refused. One that names none still decodes what it returns.
     */
    public function testDistinctRefusesAnEncryptedSelection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encDis'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);
        foreach ([
            'secret' => [Query::select(['secret'])],
            'secret ' => [Query::select(['$id', 'secret'])],
            'j.secret' => [Query::join($collection, 'j', [Query::on('owner', '$id')]), Query::select(['label', 'j.secret'])],
        ] as $attribute => $queries) {
            try {
                $database->find($collection, [Query::distinct(), ...$queries]);
                $this->fail('A distinct read selected encrypted attribute '.$attribute);
            } catch (QueryException $e) {
                $this->assertStringContainsString('Cannot select distinct encrypted attribute: '.\trim($attribute), $e->getMessage());
            }
        }

        $this->assertEqualsCanonicalizing(['shared', 'alone'], \array_map(static fn (Document $row): mixed => $row->getAttribute('label'), $database->find($collection, [Query::distinct(), Query::select(['label'])])));
        $rows = $database->find($collection, [Query::distinct(), Query::select(['*'])]);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('secret'), $rows));
        $rows = $database->find($collection, [Query::select(['secret'])]);
        $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute('secret'), $rows));
    }

    /**
     * count() and sum() over distinct rows read the rows find() returns, so they refuse the selections it refuses.
     */
    public function testCountAndSumRefuseADistinctEncryptedSelection(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || ! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encCnt'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        foreach ([
            'secret' => [Query::select(['position', 'secret'])],
            'j.secret' => [Query::join($collection, 'j', [Query::on('owner', '$id')]), Query::select(['position', 'j.secret'])],
        ] as $attribute => $queries) {
            foreach ([
                'count' => static fn (): int => $database->count($collection, [Query::distinct(), ...$queries]),
                'sum' => static fn (): int|float => $database->sum($collection, 'position', [Query::distinct(), ...$queries]),
            ] as $method => $read) {
                try {
                    $read();
                    $this->fail($method.'() read distinct encrypted attribute '.$attribute);
                } catch (QueryException $e) {
                    $this->assertSame('Cannot select distinct encrypted attribute: '.$attribute, $e->getMessage());
                }
            }
        }

        $this->assertSame(2, $database->count($collection, [Query::distinct(), Query::select(['label'])]));
        $this->assertSame(3, $database->count($collection, [Query::distinct(), Query::select(['*'])]));
        $this->assertEquals(\ord('a') + \ord('b') + \ord('c'), $database->sum($collection, 'position', [Query::distinct(), Query::select(['position'])]));
        $this->assertSame(3, $database->count($collection, [Query::select(['secret'])]));
    }

    /**
     * A join alias may hold a hyphen and be 63 characters long: a selected encrypted attribute of that join decodes
     * with the joined `$id` read beside it.
     */
    public function testJoinDecodesEncryptedSelectionsUnderAnyJoinAlias(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'encJal'.\substr(\uniqid(), -6);
        $this->createEncryptedCollection($database, $collection);

        foreach (['note-items', \str_repeat('n', 63)] as $alias) {
            $rows = $database->find($collection, [
                Query::join($collection, $alias, [Query::on('owner', '$id')]),
                Query::select(['label', $alias.'.secret']),
            ]);

            $this->assertEqualsCanonicalizing(['secret-a', 'secret-b', 'secret-c'], \array_map(static fn (Document $row): mixed => $row->getAttribute($alias.'.secret'), $rows), $alias);
        }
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
