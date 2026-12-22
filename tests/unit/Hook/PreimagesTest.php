<?php

namespace Tests\Unit\Hook;

use PDO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Unit\Cache\CountingCache;
use Tests\Unit\Event\HookFixture;
use Utopia\Cache\Adapter\Memory as CacheMemory;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Exception\Transaction as TransactionException;
use Utopia\Database\Exception\Unconfirmed as UnconfirmedException;
use Utopia\Database\Hook\Permissions;
use Utopia\Database\Hook\Preimages;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Mirror;
use Utopia\Database\Permission;
use Utopia\Database\Preimage;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipDeleteAction;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

final class PreimagesTest extends TestCase
{
    private const string POSTS = HookFixture::COLLECTION;

    /**
     * @return array<string, array{callable(): Database}>
     */
    public static function databases(): array
    {
        return [
            'memory' => [HookFixture::memory(...)],
            'sqlite' => [HookFixture::sqlite(...)],
        ];
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testEachSingleWriteGivesTheRowItLocked(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a', 'b']);

        $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));
        $database->increaseDocumentAttribute(self::POSTS, 'a', 'views', 5);
        $database->decreaseDocumentAttribute(self::POSTS, 'a', 'views', 2);
        $database->deleteDocument(self::POSTS, 'b');

        $this->assertSame(['posts/a', 'posts/a', 'posts/a', 'posts/b'], $recorder->names());
        $this->assertSame(['a', 'changed', 'changed', 'b'], $this->values($recorder, 'title'));
        $this->assertEquals([1, 1, 6, 2], $this->values($recorder, 'views'));
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testCreatesAreGivenAsNotStoredWithTheirSequence(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, []);

        $created = $database->createDocument(self::POSTS, $this->post('a'));
        $database->createDocuments(self::POSTS, [$this->post('b'), $this->post('c')]);

        $this->assertSame(['posts/a:absent', 'posts/b:absent', 'posts/c:absent'], $recorder->names());
        $this->assertNotNull($created->getSequence());
        $this->assertEquals($created->getSequence(), $recorder->captured[0]->sequence);
        foreach ($recorder->captured as $preimage) {
            $this->assertNotNull($preimage->sequence, "{$preimage->id} must carry its sequence");
        }
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testNothingIsGivenBeforeTheOutermostTransactionCommits(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a', 'b', 'c']);
        $during = null;

        $database->withTransaction(function () use ($database, $recorder, &$during): void {
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'first']));
            $database->deleteDocuments(self::POSTS, [Query::equal('$id', ['b'])]);
            $database->createDocument(self::POSTS, $this->post('d'));
            $database->updateDocuments(self::POSTS, new Document(['title' => 'batch']), [Query::equal('$id', ['c'])]);
            $database->deleteDocument(self::POSTS, 'a');
            $during = $recorder->names();
        });

        $this->assertSame([], $during);
        $this->assertSame(['posts/a', 'posts/b', 'posts/d:absent', 'posts/c', 'posts/a'], $recorder->names());
        $this->assertSame(['a', 'b', null, 'c', 'first'], $this->values($recorder, 'title'));
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testARolledBackTransactionGivesNothing(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a', 'b']);

        $failure = null;
        try {
            $database->withTransaction(function () use ($database): void {
                $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'lost']));
                $database->deleteDocuments(self::POSTS, [Query::equal('$id', ['b'])]);
                $database->createDocument(self::POSTS, $this->post('c'));
                throw new \RuntimeException('Rolled back');
            });
        } catch (\RuntimeException $error) {
            $failure = $error->getMessage();
        }

        $this->assertSame('Rolled back', $failure);

        $this->assertSame([], $recorder->names());
        $this->assertSame('a', $database->getDocument(self::POSTS, 'a')->getAttribute('title'));
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testARolledBackSavepointGivesNothingOfItsOwnInsideACommittedTransaction(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a', 'b', 'c']);

        $database->withTransaction(function () use ($database): void {
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'kept']));
            $database->withSavepoint(
                function () use ($database): void {
                    $database->updateDocument(self::POSTS, 'b', new Document(['title' => 'lost']));
                    $database->createDocument(self::POSTS, $this->post('d'));
                    throw new \RuntimeException('Savepoint rolled back');
                },
                static fn (\Throwable $error): null => null,
            );
            $database->deleteDocument(self::POSTS, 'c');
        });

        $this->assertSame(['posts/a', 'posts/c'], $recorder->names());
        $this->assertSame('b', $database->getDocument(self::POSTS, 'b')->getAttribute('title'));
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testACreateRefusedAsADuplicateGivesNothing(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a']);

        try {
            $database->createDocument(self::POSTS, $this->post('a'));
            $this->fail('The create must be refused');
        } catch (DuplicateException) {
        }
        try {
            $database->withTransaction(function () use ($database): void {
                $database->createDocument(self::POSTS, $this->post('b'));
                $database->createDocument(self::POSTS, $this->post('a'));
            });
            $this->fail('The transaction must be refused');
        } catch (DuplicateException) {
        }

        $this->assertSame([], $recorder->names());
        $this->assertTrue($database->getDocument(self::POSTS, 'b')->isEmpty());
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testABatchGivesEachRowReadAgainInItsTransaction(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a', 'b', 'c']);

        $database->updateDocuments(self::POSTS, new Document(['title' => 'batch']), [Query::equal('$id', ['a', 'b']), Query::orderAsc('views')]);
        $database->deleteDocuments(self::POSTS, [Query::equal('$id', ['b', 'c']), Query::orderAsc('views')]);

        $this->assertSame(['posts/a', 'posts/b', 'posts/b', 'posts/c'], $recorder->names());
        $this->assertSame(['a', 'b', 'batch', 'c'], $this->values($recorder, 'title'));
    }

    public function testAnUpsertGivesTheRowItReplaces(): void
    {
        [$database, $recorder] = $this->recorded(HookFixture::sqlite(...), ['a']);

        $database->upsertDocument(self::POSTS, new Document([Document::ID => 'a', 'title' => 'upserted', 'views' => 9]));
        $database->upsertDocument(self::POSTS, new Document([Document::ID => 'a', 'title' => 'again', 'views' => 9]));

        $this->assertSame([self::POSTS.'/a', self::POSTS.'/a'], $recorder->names());
        $this->assertSame(['a', 'upserted'], $this->values($recorder, 'title'));
        $this->assertTrue($recorder->captured[0]->confirmed);
    }

    public function testAnUpsertThatChangesNothingGivesTheRowItLocked(): void
    {
        [$database, $recorder] = $this->recorded(HookFixture::sqlite(...), ['a']);

        $database->upsertDocument(self::POSTS, $this->post('a'));

        $this->assertSame(['a'], $this->values($recorder, 'title'));
    }

    public function testABatchUpsertGivesTheRowsItReplacesInSequenceOrderAndNothingForTheOthers(): void
    {
        [$database, $recorder] = $this->recorded(HookFixture::sqlite(...), ['c', 'a', 'b']);

        $database->upsertDocuments(self::POSTS, \array_map(
            static fn (string $id): Document => new Document([Document::ID => $id, 'title' => 'upserted', 'views' => 9]),
            ['a', 'new', 'b', 'c'],
        ));

        $this->assertSame(['c', 'a', 'b'], $this->values($recorder, 'title'));
    }

    public function testARolledBackUpsertGivesNothing(): void
    {
        [$database, $recorder] = $this->recorded(HookFixture::sqlite(...), ['a']);

        $error = null;
        try {
            $database->withTransaction(function () use ($database): void {
                $database->upsertDocument(self::POSTS, new Document([Document::ID => 'a', 'title' => 'upserted', 'views' => 9]));
                throw new \RuntimeException('roll back');
            });
        } catch (\RuntimeException $thrown) {
            $error = $thrown;
        }

        $this->assertSame('roll back', $error->getMessage());
        $this->assertSame([], $recorder->names());
    }

    public function testCreatesThatSkipDuplicatesGiveNothing(): void
    {
        [$database, $recorder] = $this->recorded(HookFixture::sqlite(...), ['a']);

        $database->ignoreDuplicates(fn (): int => $database->createDocuments(self::POSTS, [$this->post('a'), $this->post('c')]));

        $this->assertSame([], $recorder->names());
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testWithoutAHookNothingIsGivenAndARemovedHookIsNotCalled(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a']);
        $database->removeHook($recorder);

        $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));
        $database->deleteDocuments(self::POSTS, [Query::equal('$id', ['a'])]);

        $this->assertSame([], $recorder->names());
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testAHookThatThrowsDoesNotFailTheWriteOrTheOtherHooks(callable $make): void
    {
        $database = $make();
        HookFixture::seed($database, ['a']);
        $failing = new PreimagesRecorder(throws: true);
        $recorder = new PreimagesRecorder();
        $database->addHook($failing)->addHook($recorder);

        $updated = $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));

        $this->assertSame('changed', $updated->getAttribute('title'));
        $this->assertSame(['posts/a'], $failing->names());
        $this->assertSame(['posts/a'], $recorder->names());
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testTheRowIsGivenAsStoredWithItsEncryptedAttributeStillEncrypted(callable $make): void
    {
        $database = $make();
        $sql = $database->getAdapter() instanceof SQLite;
        $database->addFilter(
            'encrypt',
            static fn (mixed $value): string => \base64_encode(\strrev((string) \json_encode($value))),
            static fn (mixed $value): mixed => \is_string($value) ? \json_decode(\strrev((string) \base64_decode($value)), true) : $value,
        );
        $database->createCollection(Collection::create(
            id: 'secrets',
            attributes: [Attribute::string(key: 'secret', size: 256, filters: ['encrypt']), Attribute::string(key: 'tags', size: 16, array: true)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any())],
        ));
        $database->createDocument('secrets', new Document([Document::ID => 's1', 'secret' => 'plain text', 'tags' => ['x', 'y']]));
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);

        $updated = $database->updateDocument('secrets', 's1', new Document(['tags' => ['z']]));

        $this->assertSame('plain text', $updated->getAttribute('secret'));
        $this->assertSame(['secrets/s1'], $recorder->names());
        $before = $recorder->captured[0]->before;
        $this->assertNotNull($before);
        $stored = $before->getAttribute('secret');
        $this->assertIsString($stored);
        $this->assertStringNotContainsString('plain text', $stored);
        $this->assertSame($sql ? '["x","y"]' : ['x', 'y'], $before->getAttribute('tags'), 'An array attribute is given as the adapter stores it');
        $this->assertSame('s1', $before->getId());
        $this->assertNotNull($before->getSequence());

        if ($sql) {
            $row = $database->getAdapter()->getDocument($database->getCollection('secrets'), 's1');
            $database->upsertDocument('secrets', new Document([Document::ID => 's1', 'tags' => ['upserted']]));
            $this->assertEquals($row, $recorder->captured[1]->before, 'An upsert gives the row as the adapter returned it');
        }
    }

    public function testOnlyARegisteredHookCostsABatchItsExtraReads(): void
    {
        $counts = [];
        foreach ([false, true] as $hooked) {
            $adapter = new CountingSQLite(new PDO('sqlite::memory:'));
            $database = HookFixture::database($adapter);
            HookFixture::seed($database, ['a', 'b', 'c']);
            if ($hooked) {
                $database->addHook(new PreimagesRecorder());
            }
            $adapter->take();

            $database->createDocuments(self::POSTS, [$this->post('d'), $this->post('e')]);
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));
            $database->updateDocuments(self::POSTS, new Document(['title' => 'batch']), [Query::equal('$id', ['a', 'b'])]);
            $database->deleteDocuments(self::POSTS, [Query::equal('$id', ['b', 'c'])]);
            $database->upsertDocuments(self::POSTS, [new Document([Document::ID => 'd', 'title' => 'upserted', 'views' => 9]), $this->post('f')]);

            $counts[$hooked ? 'hooked' : 'plain'] = $adapter->take();
        }

        [$reads, $lookups] = $counts['plain'];
        $this->assertSame([$reads + 5, $lookups + 1], $counts['hooked']);
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testAWriteRefusedAfterItLockedItsRowGivesNothing(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a']);

        $refused = false;
        try {
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => \str_repeat('x', 65)]));
        } catch (StructureException) {
            $refused = true;
        }

        $this->assertTrue($refused);
        $this->assertSame([], $recorder->names());
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testAHookDoesNotChangeWhatABatchCreateHandsItsCallback(callable $make): void
    {
        $handed = [];
        foreach ([false, true] as $hooked) {
            $database = $make();
            if ($hooked) {
                $database->addHook(new PreimagesRecorder());
            }
            $created = [];
            $database->createDocuments(self::POSTS, [$this->post('a'), $this->post('b')], onNext: function (Document $document) use (&$created): void {
                $created[] = [$document->getId(), $document->getAttribute('title'), $document->getSequence() !== null];
            });
            $handed[] = $created;
        }

        $this->assertSame($handed[0], $handed[1]);
    }

    public function testARetriedAttemptGivesNothingOfItsOwn(): void
    {
        $adapter = new FailingCommitSQLite(new PDO('sqlite::memory:'));
        $database = HookFixture::database($adapter);
        HookFixture::seed($database, ['a']);
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);
        $adapter->failNextCommit(new TransactionException('The commit failed'));

        $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));

        $this->assertSame(['posts/a'], $recorder->names());
        $this->assertSame(['a'], $this->values($recorder, 'title'));
        $this->assertTrue($recorder->captured[0]->confirmed);
    }

    public function testACommitThatCouldNotBeConfirmedGivesItsPreimagesMarked(): void
    {
        $adapter = new FailingCommitSQLite(new PDO('sqlite::memory:'));
        $database = HookFixture::database($adapter);
        HookFixture::seed($database, ['a']);
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);
        $adapter->failNextCommit(new UnconfirmedException('The commit could not be confirmed'));

        $unconfirmed = false;
        try {
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));
        } catch (UnconfirmedException) {
            $unconfirmed = true;
        }

        $this->assertTrue($unconfirmed);
        $this->assertSame(['posts/a'], $recorder->names());
        $this->assertFalse($recorder->captured[0]->confirmed);
    }

    public function testACreateUnderTenantPerDocumentCarriesTheDocumentsTenant(): void
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = (new Database(new Memory(), new Cache(new None())))
            ->setAuthorization($authorization)
            ->setDatabase('preimages_tenants')
            ->setNamespace('preimages_tenants_'.\uniqid())
            ->setSharedTables(true)
            ->setTenant(null)
            ->setTenantPerDocument(true);
        $database->create();
        $database->createCollection(Collection::create(
            id: self::POSTS,
            attributes: [Attribute::string(key: 'title', size: 64)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())],
        ));
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);

        $database->createDocument(self::POSTS, new Document([Document::ID => 'a', '$tenant' => 7, 'title' => 'seven']));
        $database->createDocuments(self::POSTS, [
            new Document([Document::ID => 'b', '$tenant' => 8, 'title' => 'eight']),
            new Document([Document::ID => 'c', '$tenant' => 9, 'title' => 'nine']),
        ]);
        $database->withTenant(8, fn (): Document => $database->updateDocument(self::POSTS, 'b', new Document(['title' => 'changed'])));

        $tenants = \array_map(static fn ($preimage): string => $preimage->id.':'.$preimage->tenant, $recorder->captured);
        $this->assertSame(['a:7', 'b:8', 'c:9', 'b:8'], $tenants);
    }

    public function testABatchUnderTenantPerDocumentGivesOnlyItsOwnTenantsRowsAlsoWithASelect(): void
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = (new Database(new Memory(), new Cache(new None())))
            ->setAuthorization($authorization)
            ->setDatabase('preimages_batch_tenants')
            ->setNamespace('preimages_batch_tenants_'.\uniqid())
            ->setSharedTables(true)
            ->setTenant(null)
            ->setTenantPerDocument(true);
        $database->create();
        $database->createCollection(Collection::create(
            id: self::POSTS,
            attributes: [Attribute::string(key: 'title', size: 64)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())],
        ));
        foreach ([7, 8] as $tenant) {
            $database->createDocument(self::POSTS, new Document([Document::ID => 'same', '$tenant' => $tenant, 'title' => 'tenant '.$tenant]));
        }
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);

        $database->withTenant(8, fn (): int => $database->updateDocuments(self::POSTS, new Document(['title' => 'changed']), [Query::select(['title'])]));
        $database->withTenant(8, fn (): int => $database->deleteDocuments(self::POSTS, [Query::select(['title'])]));

        $given = \array_map(static fn ($preimage): array => [$preimage->tenant, $preimage->before?->getAttribute('title')], $recorder->captured);
        $this->assertSame([[8, 'tenant 8'], [8, 'changed']], $given);
        $this->assertSame('tenant 7', $database->withTenant(7, fn (): Document => $database->getDocument(self::POSTS, 'same'))->getAttribute('title'));
    }

    public function testAnUpsertUnderTenantPerDocumentGivesEachRowWithItsTenant(): void
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = (new Database(new SQLite(new PDO('sqlite::memory:')), new Cache(new None())))
            ->setAuthorization($authorization)
            ->setDatabase('preimages_upsert_tenants')
            ->setNamespace('preimages_upsert_tenants_'.\uniqid())
            ->setSharedTables(true)
            ->setTenant(null)
            ->setTenantPerDocument(true);
        $database->create();
        $database->createCollection(Collection::create(
            id: self::POSTS,
            attributes: [Attribute::string(key: 'title', size: 64)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::update(Role::any()), Permission::delete(Role::any())],
        ));
        foreach ([7, 8] as $tenant) {
            $database->createDocument(self::POSTS, new Document([Document::ID => 'same', '$tenant' => $tenant, 'title' => 'tenant '.$tenant]));
        }
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);

        $database->upsertDocuments(self::POSTS, \array_map(
            static fn (int $tenant): Document => new Document([Document::ID => 'same', '$tenant' => $tenant, 'title' => 'upserted']),
            [8, 9, 7],
        ));

        $given = \array_map(static fn ($preimage): array => [$preimage->tenant, $preimage->before?->getAttribute('title')], $recorder->captured);
        $this->assertEquals([[8, 'tenant 8'], [7, 'tenant 7']], $given, 'In the order the upsert locked the rows');
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testSilencedWritesStillGiveTheirPreimages(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a']);

        $database->silent(fn (): Document => $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed'])));

        $this->assertSame(['posts/a'], $recorder->names());
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testABatchLocksItsRowsInSequenceOrderWhateverOrderItFoundThem(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a', 'b', 'c']);

        $database->updateDocuments(self::POSTS, new Document(['title' => 'batch']), [Query::orderDesc('views')]);

        $this->assertSame(['posts/a', 'posts/b', 'posts/c'], $recorder->names());
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testAReadForUpdateThatSelectsGivesNothing(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a']);

        $database->withTransaction(function () use ($database): void {
            $database->getDocument(self::POSTS, 'a', [Query::select(['title'])], forUpdate: true);
        });

        $this->assertSame([], $recorder->names());
    }

    public function testAHookOnAMirrorIsGivenTheSourcesWritesOnce(): void
    {
        $mirror = new Mirror(HookFixture::memory(), HookFixture::memory());
        HookFixture::seed($mirror, ['a']);
        $recorder = new PreimagesRecorder();
        $mirror->addHook($recorder);

        $mirror->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));
        $mirror->removeHook($recorder);
        $mirror->updateDocument(self::POSTS, 'a', new Document(['title' => 'again']));

        $this->assertSame(['posts/a'], $recorder->names());
    }

    public function testADocumentWrittenTwiceInATransactionIsGivenTwiceWithAVersionedCache(): void
    {
        $cache = new Cache(new CountingCache(new CacheMemory()));
        $database = HookFixture::database(new SQLite(new PDO('sqlite::memory:')), $cache);
        HookFixture::seed($database, ['a']);
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);
        $database->getDocument(self::POSTS, 'a');

        $database->withTransaction(function () use ($database): void {
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'first']));
            $database->getDocument(self::POSTS, 'a');
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'second']));
            $database->deleteDocument(self::POSTS, 'a');
        });

        $this->assertTrue($cache->supportsVersioning());
        $this->assertSame(['posts/a', 'posts/a', 'posts/a'], $recorder->names());
        $this->assertSame(['a', 'first', 'second'], $this->values($recorder, 'title'));
    }

    public function testAWriteInATransactionTheCallerOpenedOnTheAdapterIsGivenNotConfirmed(): void
    {
        [$database, $recorder] = $this->recorded(HookFixture::sqlite(...), ['a']);

        $database->getAdapter()->startTransaction();
        $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'lost']));
        $database->getAdapter()->rollbackTransaction();

        $this->assertSame(['posts/a'], $recorder->names());
        $this->assertFalse($recorder->captured[0]->confirmed);
        $this->assertSame('a', $database->getDocument(self::POSTS, 'a')->getAttribute('title'));
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testABatchDeleteLocksItsRowsInSequenceOrder(callable $make): void
    {
        [$database, $recorder] = $this->recorded($make, ['a', 'b', 'c']);

        $database->deleteDocuments(self::POSTS, [Query::orderDesc('views')]);

        $this->assertSame(['posts/a', 'posts/b', 'posts/c'], $recorder->names());
    }

    public function testABatchRowReplacedUnderItsIdSinceItWasFoundGivesNothing(): void
    {
        $adapter = new ReplacedRowSQLite(new PDO('sqlite::memory:'));
        $database = HookFixture::database($adapter);
        HookFixture::seed($database, ['a', 'b']);
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);
        $adapter->replaced = 'a';

        $database->updateDocuments(self::POSTS, new Document(['title' => 'batch']));

        $this->assertSame(['posts/b'], $recorder->names());
    }

    public function testASavepointRolledBackByARetryableFailureGivesNothingOfItsOwn(): void
    {
        [$database, $recorder] = $this->recorded(HookFixture::sqlite(...), ['a', 'b']);

        $database->withTransaction(function () use ($database): void {
            $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'kept']));
            try {
                $database->withSavepoint(
                    function () use ($database): void {
                        $database->updateDocument(self::POSTS, 'b', new Document(['title' => 'lost']));
                        throw new TransactionException('Retryable');
                    },
                    static fn (\Throwable $error): null => null,
                );
            } catch (TransactionException) {
            }
        });

        $this->assertSame(['posts/a'], $recorder->names());
    }

    public function testACommitThatCouldNotBeConfirmedMarksABatchToo(): void
    {
        $adapter = new FailingCommitSQLite(new PDO('sqlite::memory:'));
        $database = HookFixture::database($adapter);
        HookFixture::seed($database, ['a', 'b']);
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);
        $adapter->failNextCommit(new UnconfirmedException('The commit could not be confirmed'));

        try {
            $database->deleteDocuments(self::POSTS);
        } catch (UnconfirmedException) {
        }

        $this->assertSame(['posts/a', 'posts/b'], $recorder->names());
        $this->assertSame([false, false], \array_map(static fn ($preimage): bool => $preimage->confirmed, $recorder->captured));
    }

    public function testAHookThatIsAlsoALifecycleHookIsGivenAMirrorsWritesOnce(): void
    {
        $mirror = new Mirror(HookFixture::memory(), HookFixture::memory());
        HookFixture::seed($mirror, ['a']);
        $recorder = new PreimagesLifecycleRecorder();
        $mirror->addHook($recorder);

        $mirror->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));

        $this->assertSame(['posts/a'], $recorder->captured);
    }

    public function testAMirrorRefusesARelationshipsHookThatAlsoTakesPreimages(): void
    {
        $mirror = new Mirror(HookFixture::memory(), HookFixture::memory());
        $hook = new class () extends Relationships implements Preimages {
            /** @var list<Preimage> */
            public array $captured = [];

            #[\Override]
            public function capture(Preimage $preimage): void
            {
                $this->captured[] = $preimage;
            }
        };

        try {
            $mirror->addHook($hook);
            $this->fail('The hook was added');
        } catch (DatabaseException $error) {
            $this->assertStringContainsString('relationships hook', $error->getMessage());
        }

        $plain = HookFixture::memory();
        HookFixture::seed($plain, ['a']);
        $plain->addHook($hook);
        $plain->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));
        $this->assertCount(1, $hook->captured);
    }

    public function testABatchCreateWithAHookLeavesTheCallersDocumentsAsWithoutOne(): void
    {
        $sequences = [];
        foreach ([false, true] as $hooked) {
            $database = HookFixture::sqlite();
            if ($hooked) {
                $database->addHook(new PreimagesRecorder());
            }
            $documents = [$this->post('a'), $this->post('b')];
            $database->createDocuments(self::POSTS, $documents);
            $sequences[] = \array_map(static fn (Document $document): bool => $document->getSequence() !== null, $documents);
        }

        $this->assertSame($sequences[0], $sequences[1]);
    }

    /**
     * @param  callable(): Database  $make
     */
    #[DataProvider('databases')]
    public function testEachHookIsGivenItsOwnCopy(callable $make): void
    {
        $database = $make();
        HookFixture::seed($database, ['a']);
        $first = new PreimagesRecorder();
        $second = new PreimagesRecorder();
        $database->addHook($first)->addHook($second)->addHook($first);

        $database->updateDocument(self::POSTS, 'a', new Document(['title' => 'changed']));

        $this->assertCount(1, $first->captured);
        $this->assertNotSame($first->captured[0]->before, $second->captured[0]->before);
        $this->assertEquals($first->captured[0]->before, $second->captured[0]->before);
    }

    public function testACascadeGivesTheRowsItDeletesAndUpdates(): void
    {
        $authorization = new Authorization();
        $authorization->addRole(Role::any()->toString());
        $database = new Database(new Memory(), new Cache(new None()));
        $database->setAuthorization($authorization)->setDatabase('preimages')->setNamespace('preimages_'.\uniqid());
        $database->create();
        $database->addHook(new Relationships());
        $database->addHook(new Permissions());
        $permissions = [
            Permission::create(Role::any()),
            Permission::read(Role::any()),
            Permission::update(Role::any()),
            Permission::delete(Role::any()),
        ];
        foreach (['artists', 'albums'] as $collection) {
            $database->createCollection(Collection::create(
                id: $collection,
                attributes: [Attribute::string(key: 'status', size: 16)],
                permissions: $permissions,
                documentSecurity: false,
            ));
        }
        $database->createRelationship('artists', Relationship::oneToMany('albums', key: 'albums', twoWay: true, twoWayKey: 'artist', onDelete: RelationshipDeleteAction::Cascade));
        $database->createDocument('albums', new Document(['$id' => 'b1', 'status' => 'open']));
        $database->createDocument('albums', new Document(['$id' => 'b2', 'status' => 'open']));
        $database->createDocument('artists', new Document(['$id' => 'a1', 'status' => 'open', 'albums' => ['b1', 'b2']]));
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);

        $this->assertTrue($database->deleteDocument('artists', 'a1'));

        $this->assertSame(['artists/a1', 'albums/b1', 'albums/b2'], $recorder->names());
        $this->assertTrue($database->getDocument('albums', 'b1')->isEmpty());
    }

    /**
     * @param  callable(): Database  $make
     * @param  list<string>  $ids
     * @return array{Database, PreimagesRecorder}
     */
    private function recorded(callable $make, array $ids): array
    {
        $database = $make();
        HookFixture::seed($database, $ids);
        $recorder = new PreimagesRecorder();
        $database->addHook($recorder);

        return [$database, $recorder];
    }

    private function post(string $id): Document
    {
        return new Document([Document::ID => $id, 'title' => $id, 'views' => 1]);
    }

    /**
     * @return list<mixed> The attribute of each pre-image's row, null where none was stored
     */
    private function values(PreimagesRecorder $recorder, string $attribute): array
    {
        return \array_map(
            static fn ($preimage): mixed => $preimage->before?->getAttribute($attribute),
            $recorder->captured,
        );
    }
}
