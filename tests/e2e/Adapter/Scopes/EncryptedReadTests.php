<?php

namespace Tests\E2E\Adapter\Scopes;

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
 * Reads of attributes with the `encrypt` filter, under a filter that stores each value under a random prefix, as
 * encryption with a random IV does: equal values are stored apart.
 */
trait EncryptedReadTests
{
    private function addEncryptFilter(): void
    {
        Database::addFilter(
            'encrypt',
            static fn (mixed $value): mixed => \is_string($value) ? \bin2hex(\random_bytes(8)).'|'.$value : $value,
            static fn (mixed $value): mixed => \is_string($value) ? \substr($value, 17) : $value,
        );
    }

    /**
     * Creates a collection of three documents, each with an encrypted `secret`, a plain `label` shared by the
     * first two, and a `position`.
     */
    private function createEncryptedCollection(Database $database, string $collection): void
    {
        $this->addEncryptFilter();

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

    public function testSumRefusesAnEncryptedNumericAttribute(): void
    {
        /** @var Database $database */
        $database = $this->getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->addEncryptFilter();
        $collection = 'encSum'.\substr(\uniqid(), -6);
        $database->createCollection(Collection::create(id: $collection, attributes: [
            Attribute::integer(key: 'amount', width: IntegerWidth::Bits64, filters: ['encrypt']),
            Attribute::string(key: 'owner', size: 64),
        ], permissions: [Permission::read(Role::any()), Permission::create(Role::any())], documentSecurity: false));

        foreach ([
            'amount' => [],
            'j.amount' => [Query::join($collection, 'j', [Query::on('owner', '$id')])],
        ] as $attribute => $queries) {
            try {
                $database->sum($collection, $attribute, $queries);
                $this->fail('sum() added up encrypted attribute '.$attribute);
            } catch (QueryException $e) {
                $this->assertSame('Invalid query: Cannot aggregate encrypted attribute: '.$attribute, $e->getMessage());
            }
        }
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
     * Equal encrypted values are stored apart, so a group of one is a group of its document: a group by an encrypted
     * attribute is refused, as an aggregate of one is.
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
}
