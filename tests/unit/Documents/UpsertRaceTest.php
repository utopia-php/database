<?php

namespace Tests\Unit\Documents;

use Closure;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Tests\Unit\Documents\Interleaving\Read;
use Tests\Unit\Documents\Interleaving\SQLite;
use Tests\Unit\Event\FailingLifecycle;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Collection\Update as CollectionUpdate;
use Utopia\Database\Database;
use Utopia\Database\DateTime;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Conflict as ConflictException;
use Utopia\Database\Exception\Contention as ContentionException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Identifier as IdentifierException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Hook\Permissions;
use Utopia\Database\Hook\Relationships;
use Utopia\Database\Hook\Transform;
use Utopia\Database\Operator;
use Utopia\Database\Permission;
use Utopia\Database\Relationship;
use Utopia\Database\RelationshipDeleteAction;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

/**
 * An upsert merges what it is given onto each document as stored when it writes it, holding the rows it found until then.
 */
final class UpsertRaceTest extends TestCase
{
    private const string COLLECTION = 'players';

    private const string TEAMS = 'teams';

    private const string MEMBERS = 'members';

    private const string TEAM = 'team';

    private const string DEADLOCK = 'Deadlock found when trying to get lock';

    /**
     * @return iterable<string, array{Closure(Database, Document, string=): void}>
     */
    public static function upserts(): iterable
    {
        yield 'upsertDocuments' => [static function (Database $database, Document $document, string $collection = self::COLLECTION): void {
            $database->upsertDocuments($collection, [$document]);
        }];
        yield 'upsertDocument' => [static function (Database $database, Document $document, string $collection = self::COLLECTION): void {
            $database->upsertDocument($collection, $document);
        }];
    }

    /**
     * @return iterable<string, array{Closure(Database, Document, string=): void, Closure(Database): void}>
     */
    public static function races(): iterable
    {
        $writes = [
            'updateDocument' => static function (Database $database): void {
                $database->updateDocument(self::COLLECTION, 'player', new Document(['status' => 'banned']));
            },
            'upsertDocument' => static function (Database $database): void {
                $database->upsertDocument(self::COLLECTION, new Document([Document::ID => 'player', 'status' => 'banned']));
            },
        ];

        foreach (self::upserts() as $upsertName => [$upsert]) {
            foreach ($writes as $writeName => $write) {
                yield "{$upsertName} racing {$writeName}" => [$upsert, $write];
            }
        }
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     * @param  Closure(Database): void  $write
     */
    #[DataProvider('races')]
    public function testAWriteToAnAttributeTheUpsertLeavesOutIsKept(Closure $upsert, Closure $write): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $engine->beforeUpsert = static fn () => $engine->concurrently(self::COLLECTION, 'player', static fn () => $write($peer));

        $upsert($database, new Document([Document::ID => 'player', 'score' => 2]));

        $this->assertStored($database, 'player', 2, 'banned');
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testAWriteBetweenTheExistenceReadAndTheLockIsKept(Closure $upsert): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $fired = false;
        $this->afterExistenceRead($engine, fn () => $engine->concurrently(self::COLLECTION, 'player', $this->ban($peer, 'player')), $fired);

        $upsert($database, new Document([Document::ID => 'player', 'score' => 2]));

        $this->assertTrue($fired, 'The concurrent write ran after the existence read');
        $this->assertStored($database, 'player', 2, 'banned');
    }

    public function testAWriteBetweenTwoBatchesIsKeptByTheLaterBatch(): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['a', 'b', 'c']);
        $engine->beforeUpsert = fn () => $engine->concurrently(self::COLLECTION, 'c', $this->ban($peer, 'c'));
        $engine->reads = [];

        $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'a', 'score' => 2]),
            new Document([Document::ID => 'b', 'score' => 2]),
            new Document([Document::ID => 'c', 'score' => 2]),
        ], batchSize: 2);

        $this->assertStored($database, 'c', 2, 'banned');
        $this->assertSame(
            [[false, ['a', 'b']], [false, ['c']], [false, ['a', 'b']], [true, ['a', 'b']], [false, ['c']], [true, ['c']]],
            $this->reads($engine),
            'Every batch is checked first, then each reads its documents once and locks the ones it found in one more read',
        );
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testARetriedUpsertMergesOntoTheDocumentAsStoredAfterTheRollback(Closure $upsert): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $engine->beforeUpsert = static function (): void {
            throw new ContentionException(self::DEADLOCK);
        };
        $engine->afterRollback = $this->ban($peer, 'player');

        $upsert($database, new Document([Document::ID => 'player', 'score' => 2]));

        $this->assertSame(2, $engine->upserts, 'Rolled back once and written on the retry');
        $this->assertStored($database, 'player', 2, 'banned');
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testAnOuterTransactionRetryMergesOntoTheDocumentAsStoredAfterItsRollback(Closure $upsert): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $engine->afterRollback = $this->ban($peer, 'player');
        $document = new Document([Document::ID => 'player', 'score' => 2]);
        $attempts = 0;

        $database->withTransaction(static function () use ($database, $upsert, $document, &$attempts): void {
            $upsert($database, $document);
            if (++$attempts === 1) {
                throw new ContentionException(self::DEADLOCK);
            }
        });

        $this->assertSame(2, $attempts, 'The outer transaction rolled back once, after the upsert returned, and committed on its retry');
        $this->assertStored($database, 'player', 2, 'banned');
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testAnUpsertFailingInsideAnOuterTransactionIsRetriedOntoTheStoredDocument(Closure $upsert): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $engine->beforeUpsert = static function (): void {
            throw new ContentionException(self::DEADLOCK);
        };
        $engine->afterRollback = $this->ban($peer, 'player');
        $document = new Document([Document::ID => 'player', 'score' => 2]);
        $given = [];

        $database->withTransaction(static function () use ($database, $upsert, $document, &$given): void {
            $given[] = $document->getArrayCopy();
            $upsert($database, $document);
        });

        $this->assertSame(
            [[Document::ID => 'player', 'score' => 2], [Document::ID => 'player', 'score' => 2]],
            $given,
            'The failed upsert rolled the outer transaction back once, and its retry was given the document as given',
        );
        $this->assertStored($database, 'player', 2, 'banned');
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testARetriedUpsertStoresItsRelatedDocumentsOnce(Closure $upsert): void
    {
        [$database, $engine] = $this->relatedDatabase();
        $database->createDocument(self::TEAMS, new Document([Document::ID => self::TEAM, 'name' => 'old']));
        $failed = false;
        $engine->beforeUpsert = static function () use (&$failed): void {
            $failed = true;

            throw new ContentionException(self::DEADLOCK);
        };

        $upsert($database, new Document([
            Document::ID => self::TEAM,
            'name' => 'renamed',
            self::MEMBERS => [
                new Document([Document::ID => 'first', 'name' => 'first']),
                new Document([Document::ID => 'second', 'name' => 'second']),
            ],
        ]), self::TEAMS);

        $this->assertTrue($failed, 'The first attempt failed at its write');
        $team = $database->getDocument(self::TEAMS, self::TEAM);
        $this->assertSame('renamed', $team->getAttribute('name'), 'The retry writes the parent');
        $this->assertSame(['first', 'second'], self::ids($team->getAttribute(self::MEMBERS)), 'The parent relates each member once');
        $members = $database->find(self::MEMBERS);
        $this->assertSame(['first', 'second'], self::ids($members), 'Each member is stored once, none missing and none duplicated');
        foreach ($members as $member) {
            $this->assertSame($member->getId(), $member->getAttribute('name'), 'The member keeps the attributes it was given');
            $this->assertSame([self::TEAM], self::ids([$member->getAttribute(self::TEAM)]), 'The member relates back to the parent');
        }
    }

    /**
     * @return iterable<string, array{bool}>
     */
    public static function enclosings(): iterable
    {
        yield 'on its own' => [false];
        yield 'inside an outer transaction' => [true];
    }

    #[DataProvider('enclosings')]
    public function testAnUpsertLeavingOutARelationshipKeepsTheLinksAConcurrentWriteMade(bool $enclosed): void
    {
        [$database, $engine, $peer] = $this->relatedDatabase();
        $database->createDocument(self::MEMBERS, new Document([Document::ID => 'replaced', 'name' => 'replaced']));
        $database->createDocument(self::MEMBERS, new Document([Document::ID => 'replacement', 'name' => 'replacement']));
        $database->createDocument(self::TEAMS, new Document([Document::ID => self::TEAM, 'name' => 'old', self::MEMBERS => ['replaced']]));
        $fired = false;
        $engine->afterFind = static function (Document $collection) use ($engine, $peer, &$fired): void {
            $teams = \array_values(\array_filter($engine->reads, static fn (Read $read): bool => $read->collection === self::TEAMS));
            $last = $teams[\count($teams) - 1] ?? null;
            if ($fired || $collection->getId() !== self::MEMBERS || $last === null || ! $last->locked) {
                return;
            }
            $fired = true;
            $peer->updateDocument(self::MEMBERS, 'replaced', new Document([self::TEAM => null]));
            $peer->updateDocument(self::MEMBERS, 'replacement', new Document([self::TEAM => self::TEAM]));
        };
        $upsert = static fn (): int => $database->upsertDocuments(self::TEAMS, [new Document([Document::ID => self::TEAM, 'name' => 'renamed'])]);

        $enclosed ? $database->withTransaction($upsert) : $upsert();

        $this->assertTrue($fired, 'The concurrent write replaced the member after the upsert read the team\'s members');
        $team = $database->getDocument(self::TEAMS, self::TEAM);
        $this->assertSame('renamed', $team->getAttribute('name'));
        $this->assertSame(['replacement'], self::ids($team->getAttribute(self::MEMBERS)), 'The member the concurrent write linked stays linked');
        $this->assertNull($database->getDocument(self::MEMBERS, 'replaced')->getAttribute(self::TEAM), 'The member it unlinked stays unlinked');
    }

    #[DataProvider('enclosings')]
    public function testAnUpsertLeavingOutARelationshipKeepsALinkToADocumentItCannotRead(bool $enclosed): void
    {
        [$database] = $this->relatedDatabase();
        $database->createDocument(self::TEAMS, new Document([Document::ID => self::TEAM, 'name' => 'team', self::MEMBERS => [
            new Document([Document::ID => 'member', 'name' => 'member']),
        ]]));
        $database->skipRelationships(static fn (): bool => $database->deleteDocument(self::TEAMS, self::TEAM));
        $upsert = static fn (): int => $database->upsertDocuments(self::MEMBERS, [new Document([Document::ID => 'member', 'name' => 'renamed'])]);

        $enclosed ? $database->withTransaction($upsert) : $upsert();

        $member = $database->skipRelationships(static fn (): Document => $database->getDocument(self::MEMBERS, 'member'));
        $this->assertSame('renamed', $member->getAttribute('name'));
        $this->assertSame(self::TEAM, $member->getAttribute(self::TEAM), 'The stored link to a team the upsert could not read is kept');
    }

    public function testAnUpsertLocksOnlyTheDocumentsItFound(): void
    {
        [$database, $engine] = $this->database();
        $this->seed($database, ['player']);
        $engine->reads = [];

        $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'player', 'score' => 2]),
            new Document([Document::ID => 'rookie', 'score' => 1, 'status' => 'active']),
            new Document([Document::ID => 'newcomer', 'score' => 1, 'status' => 'active']),
        ]);

        $this->assertSame([['player']], $this->locked($engine), 'The batch locks only the stored document, in one read');
        $this->assertSame(
            [['player', 'rookie', 'newcomer'], ['rookie', 'newcomer']],
            $this->unlocked($engine),
            'The batch reads every document once, then the ones it missed together, never one at a time',
        );
        $this->assertStored($database, 'player', 2, 'active');
        $this->assertStored($database, 'rookie', 1, 'active');
        $this->assertStored($database, 'newcomer', 1, 'active');
    }

    public function testAnUpsertOfOnlyNewDocumentsLocksNothing(): void
    {
        [$database, $engine] = $this->database();
        $engine->reads = [];

        $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'rookie', 'score' => 1, 'status' => 'active']),
        ]);

        $this->assertSame([[false, ['rookie']]], $this->reads($engine), 'A batch that finds no stored document locks nothing');
        $this->assertStored($database, 'rookie', 1, 'active');
    }

    public function testABatchAcrossTenantsLocksEachTenantsStoredDocumentsInOneRead(): void
    {
        [$database, $engine, $peer] = $this->database(tenantPerDocument: true);
        foreach ([1, 2] as $tenant) {
            $database->createDocument(self::COLLECTION, new Document([Document::ID => 'player', Document::TENANT => $tenant, 'score' => 1, 'status' => 'active']));
        }
        $engine->beforeUpsert = function () use ($engine, $peer): void {
            foreach ([1, 2] as $tenant) {
                $engine->concurrently(self::COLLECTION, 'player', fn () => $peer->withTenant($tenant, $this->ban($peer, 'player')), $tenant);
            }
        };
        $engine->reads = [];

        $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'player', Document::TENANT => 1, 'score' => 2]),
            new Document([Document::ID => 'rookie', Document::TENANT => 1, 'score' => 1, 'status' => 'active']),
            new Document([Document::ID => 'player', Document::TENANT => 2, 'score' => 2]),
            new Document([Document::ID => 'newcomer', Document::TENANT => 3, 'score' => 1, 'status' => 'active']),
        ]);

        $this->assertSame(
            [[1, ['player']], [2, ['player']]],
            $this->lockedByTenant($engine),
            'Each tenant with stored documents locks them in one read, and a tenant with none locks nothing',
        );
        foreach ([1, 2] as $tenant) {
            $this->assertStored($database, 'player', 2, 'banned', $tenant);
        }
        $this->assertStored($database, 'rookie', 1, 'active', 1);
        $this->assertStored($database, 'newcomer', 1, 'active', 3);
    }

    public function testACaseVariantOfAStoredIdInTheSameBatchIsRefusedBeforeAnyWrite(): void
    {
        [$database] = $this->database();
        $this->seed($database, ['abc']);

        $this->upsertCaseVariants($database, batchSize: 2);

        $this->assertStored($database, 'abc', 1, 'active');
    }

    public function testACaseVariantOfAStoredIdInALaterBatchIsRefusedBeforeAnyWrite(): void
    {
        [$database] = $this->database();
        $this->seed($database, ['abc']);

        $this->upsertCaseVariants($database, batchSize: 1);

        $this->assertStored($database, 'abc', 1, 'active');
    }

    public function testADuplicateIdFailsTheUpsertBeforeAnyBatchIsWritten(): void
    {
        [$database] = $this->database();
        $this->seed($database, ['player']);

        try {
            $database->upsertDocuments(self::COLLECTION, [
                new Document([Document::ID => 'first', 'score' => 1, 'status' => 'active']),
                new Document([Document::ID => 'second', 'score' => 1, 'status' => 'active']),
                new Document([Document::ID => 'first', 'score' => 2, 'status' => 'active']),
            ], batchSize: 1);
            $this->fail('An upsert that names a document twice must be refused');
        } catch (DuplicateException) {
        }

        $this->assertTrue($database->getDocument(self::COLLECTION, 'first')->isEmpty(), 'No batch of the refused upsert is written');
        $this->assertTrue($database->getDocument(self::COLLECTION, 'second')->isEmpty(), 'No batch of the refused upsert is written');
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testAnUpsertCreatingADocumentAnotherWriterCreatedFirstMergesOntoIt(Closure $upsert): void
    {
        [$database, $engine, $peer] = $this->database();
        $fired = false;
        $this->afterExistenceRead($engine, static function () use ($peer): void {
            $peer->upsertDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'status' => 'banned']));
        }, $fired);

        $upsert($database, new Document([Document::ID => 'rookie', 'score' => 1]));

        $this->assertTrue($fired, 'The other writer created the document after the existence read missed it');
        $this->assertStored($database, 'rookie', 1, 'banned');
        $this->assertSame(2, $engine->upserts, 'The create failed on the stored document, and the retry updated it');
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function deadlocks(): iterable
    {
        yield 'deadlock on MySQL and MariaDB, serialization failure on PostgreSQL' => ['40001'];
        yield 'deadlock on PostgreSQL' => ['40P01'];
    }

    #[DataProvider('deadlocks')]
    public function testALockingReadIsRepeatedAfterADeadlock(string $state): void
    {
        [$database, $engine, $peer] = $this->database();
        $failures = 0;
        $this->failLockingRead($engine, $peer, new ContentionException(self::DEADLOCK, $state), 2, $failures);

        $database->upsertDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'score' => 1]));

        $this->assertSame(2, $failures, 'The read failed twice and succeeded on its last attempt');
        $this->assertSame(2, $engine->upserts, 'The create collided, and the retry updated the document once');
        $this->assertStored($database, 'rookie', 1, 'banned');
    }

    /**
     * @return iterable<string, array{string, string, int, int}>
     */
    public static function lockFailures(): iterable
    {
        yield 'a deadlock on every attempt' => [self::DEADLOCK, '40001', 3, 3];
        yield 'a lock wait timeout' => ['Lock wait timeout exceeded', 'HY000', 1, 1];
    }

    #[DataProvider('lockFailures')]
    public function testALockingReadThatKeepsFailingOrTimesOutFailsTheUpsert(string $message, string $state, int $times, int $expected): void
    {
        [$database, $engine, $peer] = $this->database();
        $error = new ContentionException($message, $state);
        $failures = 0;
        $this->failLockingRead($engine, $peer, $error, $times, $failures);

        try {
            $database->upsertDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'score' => 1]));
            $this->fail('The upsert must fail with the error of the read');
        } catch (ContentionException $thrown) {
            $this->assertSame($error, $thrown);
        }

        $this->assertSame($expected, $failures);
        $this->assertSame(1, $engine->upserts, 'Nothing is written after the read failed');
    }

    public function testALockingReadInAnOuterTransactionIsNotRepeatedOnItsOwn(): void
    {
        [$database, $engine, $peer] = $this->database();
        $failures = 0;
        $this->failLockingRead($engine, $peer, new ContentionException(self::DEADLOCK, '40001'), 1, $failures);
        $outcomes = [];

        $database->withTransaction(static function () use ($database, &$outcomes): void {
            try {
                $database->upsertDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'score' => 1, 'status' => 'active']));
                $outcomes[] = 'written';
            } catch (ContentionException $error) {
                $outcomes[] = $error->getMessage();

                throw $error;
            }
        });

        $this->assertSame(1, $failures);
        $this->assertSame([self::DEADLOCK, 'written'], $outcomes, 'The upsert fails at once, and the outer transaction runs again as a whole');
        $this->assertStored($database, 'rookie', 1, 'active');
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testAnUpsertCreatesADocumentWhoseCollidingOneWasDeletedMeanwhile(Closure $upsert): void
    {
        [$database, $engine, $peer] = $this->database();
        $fired = false;
        $deleted = false;
        $this->collideAndDelete($engine, $peer, $fired, $deleted);

        $upsert($database, new Document([Document::ID => 'rookie', 'score' => 1, 'status' => 'active']));

        $this->assertTrue($fired && $deleted, 'The other writer created the document after the existence read and deleted it after the collision');
        $this->assertSame(2, $engine->upserts, 'The create collided once and then succeeded');
        $this->assertStored($database, 'rookie', 1, 'active');
    }

    public function testAnIncreaseIsAppliedOnceWhenTheCollidingDocumentWasDeletedMeanwhile(): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $fired = false;
        $deleted = false;
        $this->collideAndDelete($engine, $peer, $fired, $deleted, ['rookie']);

        $database->upsertDocuments(self::COLLECTION, [
            new Document([Document::ID => 'player', 'score' => 1]),
            new Document([Document::ID => 'rookie', 'score' => 1, 'status' => 'active']),
        ], increase: 'score');

        $this->assertTrue($fired && $deleted);
        $this->assertSame(2, $engine->upserts);
        $this->assertStored($database, 'player', 2, 'active');
        $this->assertStored($database, 'rookie', 1, 'active');
    }

    /**
     * @return iterable<string, array{bool, int}>
     */
    public static function repeatedCollisions(): iterable
    {
        yield 'on its own, until the limit' => [false, 3];
        yield 'in an outer transaction, at once' => [true, 1];
    }

    #[DataProvider('repeatedCollisions')]
    public function testAnUpsertWhoseCollidingDocumentIsAlwaysGoneFailsAsADuplicate(bool $enclosed, int $expected): void
    {
        [$database, $engine, $peer] = $this->database();
        // Created in the write's own transaction, so that the rollback removes it before the next read
        $collide = static function () use ($engine, $peer, &$collide): void {
            $peer->createDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'status' => 'banned']));
            $engine->beforeUpsert = $collide;
        };
        $engine->beforeUpsert = $collide;
        $upsert = static fn (): int => $database->upsertDocuments(self::COLLECTION, [new Document([Document::ID => 'rookie', 'score' => 1])]);

        try {
            $enclosed ? $database->withTransaction($upsert) : $upsert();
            $this->fail('The collision reaches the caller');
        } catch (DuplicateException $error) {
            $this->assertSame('Document already exists', $error->getMessage());
        }

        $this->assertSame($expected, $engine->upserts);
        $this->assertTrue($database->getDocument(self::COLLECTION, 'rookie')->isEmpty());
    }

    public function testACollisionOfARelatedDocumentIsNotRetried(): void
    {
        [$database, $engine] = $this->relatedDatabase();
        $engine->addTransform('collision', new class () implements Transform {
            #[\Override]
            public function transform(Event $event, string $query): string
            {
                if ($event === Event::DocumentCreate) {
                    throw new IdentifierException('Document already exists');
                }

                return $query;
            }
        });

        try {
            $database->upsertDocument(self::TEAMS, new Document([Document::ID => self::TEAM, 'name' => 'team', self::MEMBERS => [
                new Document([Document::ID => 'member', 'name' => 'member']),
            ]]));
            $this->fail('The collision of the related document reaches the caller');
        } catch (IdentifierException) {
        }

        $attempts = \array_filter($engine->reads, static fn (Read $read): bool => $read->collection === self::TEAMS && $read->ids === [self::TEAM]);
        $this->assertCount(1, $attempts, 'The upsert looks for its document once, so it made one attempt');
        $this->assertSame(0, $engine->upserts, 'It fails before it writes its own document');
    }

    public function testAnUpsertCreatingADocumentAnotherWriterCreatedFirstUnderTheSameSequenceMergesOntoIt(): void
    {
        [$database, $engine, $peer] = $this->database();
        $fired = false;
        $this->afterExistenceRead($engine, static function () use ($peer): void {
            $peer->withPreserveSequence(true, static fn (): Document => $peer->upsertDocument(
                self::COLLECTION,
                new Document([Document::ID => 'rookie', Document::SEQUENCE => '7', 'status' => 'banned']),
            ));
        }, $fired);

        $database->withPreserveSequence(true, static fn (): int => $database->upsertDocuments(
            self::COLLECTION,
            [new Document([Document::ID => 'rookie', Document::SEQUENCE => '7', 'score' => 1])],
        ));

        $this->assertTrue($fired, 'The other writer created the document after the existence read missed it');
        $this->assertStored($database, 'rookie', 1, 'banned');
        $this->assertSame('7', $database->getDocument(self::COLLECTION, 'rookie')->getSequence());
    }

    public function testABatchWhoseCreateCollidesWithoutATransactionIsNotWrittenAgain(): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $engine->standalone = true;
        $fired = false;
        $engine->afterFind = static function (Document $collection) use ($engine, $peer, &$fired): void {
            $read = $engine->reads[\count($engine->reads) - 1] ?? null;
            if ($fired || $collection->getId() !== self::COLLECTION || $read === null || $read->ids !== ['rookie']) {
                return;
            }
            $fired = true;
            $peer->upsertDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'status' => 'banned']));
        };

        try {
            $database->upsertDocuments(self::COLLECTION, [
                new Document([Document::ID => 'player', 'score' => 1]),
                new Document([Document::ID => 'rookie', 'score' => 1]),
            ], increase: 'score');
            $this->fail('A create another writer won must fail the batch when nothing rolls the batch back');
        } catch (DuplicateException) {
        }

        $this->assertTrue($fired, 'The other writer created the document after the batch read it as missing');
        $this->assertStored($database, 'player', 2, 'active');
        $this->assertSame(1, $engine->upserts, 'The increase that took effect is not applied again');
    }

    public function testADuplicateRaisedAfterTheBatchCommittedIsNotRetried(): void
    {
        [$database, $engine] = $this->database();
        $database->addHook(new FailingLifecycle(Event::DocumentPurge, new DuplicateException('A purge listener failed')));

        $given = new Document([Document::ID => 'rookie', 'score' => 1, 'status' => 'active']);
        try {
            $database->upsertDocuments(self::COLLECTION, [$given], increase: 'score');
            $this->fail('The purge listener\'s failure reaches the caller');
        } catch (DuplicateException $error) {
            $this->assertSame('A purge listener failed', $error->getMessage());
        }

        $this->assertSame(1, $engine->upserts, 'The committed batch is not written again');
        $this->assertNotNull($given->getUpdatedAt(), 'The given document holds what was written');
        $this->assertStored($database, 'rookie', 1, 'active');
    }

    public function testTwoNewDocumentsWhoseIdsDifferOnlyInCaseAreRefusedWithoutRetrying(): void
    {
        [$database, $engine] = $this->database();

        try {
            $database->upsertDocuments(self::COLLECTION, [
                new Document([Document::ID => 'abc', 'score' => 1, 'status' => 'active']),
                new Document([Document::ID => 'ABC', 'score' => 2, 'status' => 'active']),
            ]);
            $this->fail('Two new documents the engine stores under one id must be refused');
        } catch (DuplicateException) {
        }

        $this->assertSame(1, $engine->upserts, 'A collision the retry cannot resolve is not written again');
        $this->assertTrue($database->getDocument(self::COLLECTION, 'abc')->isEmpty(), 'Neither document is stored');
    }

    /**
     * @return iterable<string, array{int<1, max>}>
     */
    public static function batchSizes(): iterable
    {
        yield 'in the same batch' => [2];
        yield 'in a later batch' => [1];
    }

    /**
     * @param  int<1, max>  $batchSize
     */
    #[DataProvider('batchSizes')]
    public function testAnUnchangedStoredDocumentAndACaseVariantOfItAreRefused(int $batchSize): void
    {
        [$database] = $this->database();
        $this->seed($database, ['abc']);

        try {
            $database->upsertDocuments(self::COLLECTION, [
                new Document([Document::ID => 'abc', 'score' => 1]),
                new Document([Document::ID => 'ABC', 'score' => 3]),
            ], batchSize: $batchSize);
            $this->fail('An upsert that names a stored document twice, once unchanged, must be refused');
        } catch (DuplicateException) {
        }

        $this->assertStored($database, 'abc', 1, 'active');
    }

    public function testADocumentRenamedToAnotherIdAfterTheExistenceReadIsLeftAsItIs(): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['player']);
        $fired = false;
        $this->afterExistenceRead($engine, fn (): Document => $peer->updateDocument(self::COLLECTION, 'player', new Document([Document::ID => 'retired'])), $fired);

        $this->assertSame(1, $database->upsertDocuments(self::COLLECTION, [new Document([Document::ID => 'player', 'score' => 2])]));

        $this->assertSame(1, $database->getDocument(self::COLLECTION, 'retired')->getAttribute('score'), 'The upsert named another document');
        $this->assertSame(2, $database->getDocument(self::COLLECTION, 'player')->getAttribute('score'));
        $this->assertSame(2, $database->count(self::COLLECTION));
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testARenameBetweenTheExistenceReadAndTheLockUpdatesTheRenamedDocument(Closure $upsert): void
    {
        [$database, $engine, $peer] = $this->database();
        $this->seed($database, ['abc']);
        $fired = false;
        $this->afterExistenceRead($engine, static function () use ($peer): void {
            $peer->updateDocument(self::COLLECTION, 'abc', new Document([Document::ID => 'ABC']));
        }, $fired);

        $upsert($database, new Document([Document::ID => 'abc', 'score' => 2]));

        $this->assertTrue($fired, 'The rename ran after the existence read');
        $this->assertSame('ABC', $database->getDocument(self::COLLECTION, 'ABC')->getId(), 'The document keeps the id it was renamed to');
        $this->assertStored($database, 'ABC', 2, 'active');
    }

    /**
     * @param  Closure(Database, Document, string=): void  $upsert
     */
    #[DataProvider('upserts')]
    public function testAnUpdateIsStampedAfterTheStoredUpdateTime(Closure $upsert): void
    {
        [$database] = $this->database();
        $this->seed($database, ['player']);
        $future = DateTime::format(new \DateTime('+1 hour'));
        $database->withPreserveDates(true, static fn (): Document => $database->updateDocument(
            self::COLLECTION,
            'player',
            new Document([Document::UPDATED_AT => $future]),
        ));

        $upsert($database, new Document([Document::ID => 'player', 'score' => 2]));

        $updatedAt = $database->getDocument(self::COLLECTION, 'player')->getUpdatedAt();
        $this->assertNotNull($updatedAt);
        $this->assertGreaterThan(new \DateTime($future), new \DateTime($updatedAt), 'The update is stamped after the stored update time');
    }

    public function testAnUpsertLeavesTheGivenOperatorsAsGiven(): void
    {
        [$database] = $this->database();
        $this->seed($database, ['player']);
        $operator = Operator::stringConcat('!');

        $document = new Document([Document::ID => 'player', 'status' => $operator]);

        $database->upsertDocuments(self::COLLECTION, [$document]);

        $this->assertSame('', $operator->getAttribute(), 'The given operator is not named after its attribute');
        $this->assertInstanceOf(Operator::class, $document->getAttribute('status'), 'The given document holds an operator, not what it resolved to');
        $this->assertStored($database, 'player', 1, 'active!');
    }

    public function testTheExistenceReadRunsBeforeTheBatchTransactionBegins(): void
    {
        [$database, $engine] = $this->database();
        $this->seed($database, ['player']);
        $engine->reads = [];

        $database->upsertDocuments(self::COLLECTION, [new Document([Document::ID => 'player', 'score' => 2])]);

        $this->assertSame(
            [[false, false], [true, true]],
            $this->transactions($engine),
            'The batch transaction reads the stored document first under its lock, so later reads see what was committed by then',
        );
    }

    public function testAGivenDocumentThatChangesNothingHoldsTheStoredDocument(): void
    {
        [$database] = $this->database();
        $this->seed($database, ['player']);
        $document = new Document([Document::ID => 'player', 'score' => 1]);

        $this->assertSame(0, $database->upsertDocuments(self::COLLECTION, [$document]), 'Nothing changed, so nothing is written');

        $this->assertSame('active', $document->getAttribute('status'), 'The given document holds the stored attribute it left out');
        $this->assertSame(1, $document->getAttribute('score'));
        $this->assertSame($database->getDocument(self::COLLECTION, 'player')->getSequence(), $document->getSequence());
    }

    public function testTheGivenDocumentsAreLeftAsGivenInATransactionBegunOnTheAdapter(): void
    {
        [$database, $engine] = $this->database();
        $this->seed($database, ['player']);
        $document = new Document([Document::ID => 'player', 'score' => 2]);

        $engine->startTransaction();
        $database->upsertDocuments(self::COLLECTION, [$document]);
        $engine->rollbackTransaction();

        $this->assertNull($document->getAttribute('status'), 'The rolled back write is never published to the given document');
        $this->assertStored($database, 'player', 1, 'active');
    }

    public function testTheGivenDocumentsAreLeftAsGivenWhenTheCommitIsNotConfirmed(): void
    {
        [$database, $engine] = $this->database();
        $this->seed($database, ['player']);
        $document = new Document([Document::ID => 'player', 'score' => 2]);

        $engine->startTransaction();
        $database->withTransaction(static fn (): int => $database->upsertDocuments(self::COLLECTION, [$document]));
        $engine->rollbackTransaction();

        $this->assertNull($document->getAttribute('status'), 'A commit the adapter\'s own transaction still holds is not confirmed');
        $this->assertStored($database, 'player', 1, 'active');
    }

    public function testTheGivenDocumentsHoldWhatWasWrittenOnceCommitted(): void
    {
        [$database] = $this->database();
        $this->seed($database, ['player']);
        $stored = new Document([Document::ID => 'player', 'score' => 2]);
        $created = new Document(['score' => 1, 'status' => 'active']);

        $database->withTransaction(function () use ($database, $stored, $created): void {
            $database->upsertDocuments(self::COLLECTION, [$stored, $created]);

            $this->assertNull($stored->getAttribute('status'), 'Until the transaction commits, the given document is as given');
        });

        $this->assertSame('active', $stored->getAttribute('status'), 'The given document holds the stored attribute it left out');
        $this->assertSame(2, $stored->getAttribute('score'));
        $this->assertNotNull($stored->getUpdatedAt());
        $this->assertNotSame('', $created->getId(), 'A document given without an id holds the one it was created under');
        $this->assertStored($database, $created->getId(), 1, 'active');
    }

    /**
     * @return iterable<string, array{array<string, mixed>, class-string<DatabaseException>}>
     */
    public static function refusals(): iterable
    {
        yield 'an invalid attribute' => [[Document::ID => 'last', 'score' => 'many'], StructureException::class];
        yield 'an update the caller may not make' => [[Document::ID => 'player', 'score' => 2], AuthorizationException::class];
        yield 'an update of a document changed after the request' => [[Document::ID => 'player', 'score' => 2], ConflictException::class];
    }

    /**
     * @param  array<string, mixed>  $refused
     * @param  class-string<DatabaseException>  $expected
     */
    #[DataProvider('refusals')]
    public function testADocumentRefusedInALaterBatchLeavesNoEarlierBatchWritten(array $refused, string $expected): void
    {
        [$database, $engine] = $this->database();
        $this->seed($database, ['player']);
        if ($expected === AuthorizationException::class) {
            $database->updateCollection(self::COLLECTION, new CollectionUpdate(permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        }
        $documents = [];
        for ($index = 0; $index < Database::BATCH_SIZE; $index++) {
            $documents[] = new Document([Document::ID => "new{$index}", 'score' => 1]);
        }
        $documents[] = new Document($refused);
        $upsert = static fn (): int => $database->upsertDocuments(self::COLLECTION, $documents);

        $thrown = null;
        try {
            $expected === ConflictException::class ? $database->withRequestTimestamp(new \DateTime('-1 hour'), $upsert) : $upsert();
        } catch (DatabaseException $error) {
            $thrown = $error::class;
        }

        $this->assertSame($expected, $thrown);
        $this->assertSame(0, $engine->upserts, 'No batch reaches the engine');
        $this->assertSame(1, $database->count(self::COLLECTION));
        $this->assertNull($documents[0]->getUpdatedAt(), 'The given documents are left as given');
    }

    public function testAnUnchangedUpsertOfADocumentWhoseRelatedDocumentsTheCallerCannotReadIsAccepted(): void
    {
        [$database, $engine] = $this->relatedDatabase();
        $this->createTeam($database);
        $database->updateCollection(self::MEMBERS, new CollectionUpdate(permissions: [Permission::create(Role::any())]));

        $given = new Document([Document::ID => self::TEAM, 'name' => 'team']);
        $this->assertSame(0, $database->upsertDocuments(self::TEAMS, [$given]));
        $this->assertSame(0, $engine->upserts);
        $this->assertSame(['member'], self::ids($given->getAttribute(self::MEMBERS)));
    }

    public function testAnUnchangedUpsertHoldsTheRelatedDocumentsOfItsOwnTenant(): void
    {
        [$database] = $this->relatedDatabase(tenantPerDocument: true);
        foreach ([1, 2] as $tenant) {
            $database->withTenant($tenant, fn () => $this->createTeam($database, "member{$tenant}", $tenant));
        }

        $given = [];
        foreach ([1, 2] as $tenant) {
            $given[$tenant] = new Document([Document::ID => self::TEAM, Document::TENANT => $tenant, 'name' => 'team']);
        }
        $this->assertSame(0, $database->withTenant(3, fn (): int => $database->upsertDocuments(self::TEAMS, $given)));

        foreach ([1, 2] as $tenant) {
            $this->assertSame(["member{$tenant}"], self::ids($given[$tenant]->getAttribute(self::MEMBERS)));
        }
    }

    private function createTeam(Database $database, string $member = 'member', ?int $tenant = null): void
    {
        $owner = $tenant === null ? [] : [Document::TENANT => $tenant];
        $database->createDocument(self::TEAMS, new Document([Document::ID => self::TEAM, 'name' => 'team', self::MEMBERS => [
            new Document([Document::ID => $member, 'name' => $member] + $owner),
        ]] + $owner));
    }

    private function assertStored(Database $database, string $id, int $score, string $status, ?int $tenant = null): void
    {
        $read = static fn (): Document => $database->getDocument(self::COLLECTION, $id);
        $document = $tenant === null ? $read() : $database->withTenant($tenant, $read);

        $this->assertSame($score, $document->getAttribute('score'), "The upsert writes the score it was given to {$id}");
        $this->assertSame($status, $document->getAttribute('status'), "The status of {$id} is the one written last, never reverted by a merge onto a stale read");
    }

    /**
     * @return Closure(): Document
     */
    private function ban(Database $peer, string $id): Closure
    {
        return static fn (): Document => $peer->updateDocument(self::COLLECTION, $id, new Document(['status' => 'banned']));
    }

    /**
     * Have the peer create the document right after the upsert's existence read, and delete it once the collision
     * rolled the upsert back.
     *
     * @param  list<string>|null  $ids  The ids the existence read's last find asks for, any when null
     */
    private function collideAndDelete(SQLite $engine, Database $peer, bool &$fired, bool &$deleted, ?array $ids = null): void
    {
        $this->afterExistenceRead($engine, static function () use ($engine, $peer, &$deleted): void {
            $peer->upsertDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'status' => 'banned']));
            $engine->afterRollback = static function () use ($peer, &$deleted): void {
                $deleted = $peer->getAuthorization()->skip(static fn (): bool => $peer->deleteDocument(self::COLLECTION, 'rookie'));
            };
        }, $fired, $ids);
    }

    /**
     * Have the peer create the document right after the upsert's existence read, and fail the reads that follow the
     * collision with the given error, as many times as given.
     */
    private function failLockingRead(SQLite $engine, Database $peer, ContentionException $error, int $times, int &$failures): void
    {
        $created = false;
        $engine->afterFind = static function (Document $collection) use ($engine, $peer, $error, $times, &$created, &$failures): void {
            if ($collection->getId() !== self::COLLECTION) {
                return;
            }
            if (! $created) {
                $created = true;
                $peer->upsertDocument(self::COLLECTION, new Document([Document::ID => 'rookie', 'status' => 'banned']));

                return;
            }
            if ($engine->upserts > 0 && $failures < $times) {
                $failures++;

                throw $error;
            }
        };
    }

    /**
     * Run a write once, right after the first read of the collection that locks nothing: the upsert's existence read.
     *
     * @param  Closure(): mixed  $write
     * @param  list<string>|null  $ids  The ids the read asks for, any when null
     */
    private function afterExistenceRead(SQLite $engine, Closure $write, bool &$fired, ?array $ids = null): void
    {
        $engine->afterFind = static function (Document $collection) use ($engine, $write, &$fired, $ids): void {
            $read = $engine->reads[\array_key_last($engine->reads) ?? 0] ?? null;
            if ($fired || $collection->getId() !== self::COLLECTION || $read === null || $read->locked || ($ids !== null && $read->ids !== $ids)) {
                return;
            }
            $fired = true;
            $write();
        };
    }

    /**
     * @param  int<1, max>  $batchSize
     */
    private function upsertCaseVariants(Database $database, int $batchSize): void
    {
        try {
            $database->upsertDocuments(self::COLLECTION, [
                new Document([Document::ID => 'abc', 'score' => 2]),
                new Document([Document::ID => 'ABC', 'score' => 3]),
            ], batchSize: $batchSize);
            $this->fail('An upsert that names a stored document twice, once by a case variant of its id, must be refused');
        } catch (DuplicateException) {
        }
    }

    /**
     * @return list<array{bool, list<string>}>
     */
    private function reads(SQLite $engine): array
    {
        $reads = [];
        foreach ($engine->reads as $read) {
            if ($read->collection === self::COLLECTION) {
                $reads[] = [$read->locked, $read->ids];
            }
        }

        return $reads;
    }

    /**
     * @return list<array{bool, bool}> Whether each read of the collection ran in a transaction, and whether it locked
     */
    private function transactions(SQLite $engine): array
    {
        $reads = [];
        foreach ($engine->reads as $read) {
            if ($read->collection === self::COLLECTION) {
                $reads[] = [$read->transaction, $read->locked];
            }
        }

        return $reads;
    }

    /**
     * @return list<list<string>>
     */
    private function locked(SQLite $engine): array
    {
        $reads = [];
        foreach ($this->reads($engine) as [$locked, $ids]) {
            if ($locked) {
                $reads[] = $ids;
            }
        }

        return $reads;
    }

    /**
     * @return list<list<string>>
     */
    private function unlocked(SQLite $engine): array
    {
        $reads = [];
        foreach ($this->reads($engine) as [$locked, $ids]) {
            if (! $locked) {
                $reads[] = $ids;
            }
        }

        return $reads;
    }

    /**
     * @return list<array{int|string|null, list<string>}>
     */
    private function lockedByTenant(SQLite $engine): array
    {
        $reads = [];
        foreach ($engine->reads as $read) {
            if ($read->collection === self::COLLECTION && $read->locked) {
                $reads[] = [$read->tenant, $read->ids];
            }
        }
        \sort($reads);

        return $reads;
    }

    /**
     * @return list<string>
     */
    private static function ids(mixed $documents): array
    {
        $ids = [];
        foreach (\is_array($documents) ? $documents : [] as $document) {
            if ($document instanceof Document) {
                $ids[] = $document->getId();
            } elseif (\is_string($document)) {
                $ids[] = $document;
            }
        }
        \sort($ids);

        return $ids;
    }

    /**
     * @return array{Database, SQLite, Database}
     */
    private function database(bool $tenantPerDocument = false): array
    {
        $engine = SQLite::inMemory();
        $namespace = 'upsert_race_'.\uniqid();
        $database = $this->connect($engine, $namespace, $tenantPerDocument);
        $database->create();

        $database->createCollection(Collection::create(
            id: self::COLLECTION,
            attributes: [
                Attribute::integer(key: 'score'),
                Attribute::string(key: 'status', size: 32),
            ],
            permissions: [
                Permission::create(Role::any()),
                Permission::read(Role::any()),
                Permission::update(Role::any()),
            ],
            documentSecurity: false,
        ));

        return [$database, $engine, $this->connect($engine->peer(), $namespace, $tenantPerDocument)];
    }

    /**
     * @return array{Database, SQLite, Database}
     */
    private function relatedDatabase(bool $tenantPerDocument = false): array
    {
        $engine = SQLite::inMemory();
        $namespace = 'upsert_race_'.\uniqid();
        $database = $this->connect($engine, $namespace, $tenantPerDocument)
            ->addHook(new Permissions())
            ->addHook(new Relationships());
        $database->create();

        foreach ([self::TEAMS, self::MEMBERS] as $collection) {
            $database->createCollection(Collection::create(
                id: $collection,
                attributes: [Attribute::string(key: 'name', size: 32)],
                permissions: [
                    Permission::create(Role::any()),
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
                documentSecurity: false,
            ));
        }
        $database->createRelationship(self::TEAMS, Relationship::oneToMany(
            self::MEMBERS,
            self::MEMBERS,
            twoWay: true,
            twoWayKey: self::TEAM,
            onDelete: RelationshipDeleteAction::SetNull,
        ));

        $peer = $this->connect($engine->peer(), $namespace, $tenantPerDocument)
            ->addHook(new Permissions())
            ->addHook(new Relationships());

        return [$database, $engine, $peer];
    }

    private function connect(Adapter $adapter, string $namespace, bool $tenantPerDocument): Database
    {
        $database = (new Database($adapter, new Cache(new None())))
            ->setDatabase('race')
            ->setNamespace($namespace)
            ->setAuthorization(new Authorization());

        if ($tenantPerDocument) {
            $database
                ->setSharedTables(true)
                ->setTenant(null)
                ->setTenantPerDocument(true);
        }

        return $database;
    }

    /**
     * @param  list<string>  $ids
     */
    private function seed(Database $database, array $ids): void
    {
        foreach ($ids as $id) {
            $database->createDocument(self::COLLECTION, new Document([Document::ID => $id, 'score' => 1, 'status' => 'active']));
        }
    }
}
