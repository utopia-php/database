<?php

namespace Tests\Unit\Adapter;

use Closure;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;
use Swoole\Runtime;
use Utopia\Cache\Adapter\None;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Pool;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;
use Utopia\Pools\Adapter\Stack;
use Utopia\Pools\Pool as UtopiaPool;

use function Swoole\Coroutine\run;

final class PoolCoroutineTransactionTest extends TestCase
{
    private const int TENANT = 1;

    private const int CHILD_TENANT = 2;

    #[\Override]
    protected function setUp(): void
    {
        if (! \extension_loaded('swoole')) {
            $this->markTestSkipped('ext-swoole is required for coroutines sharing a pool');
        }
    }

    public function testASiblingRunsOutsideAnotherCoroutinesTransaction(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 2);
        $seen = [];

        $this->inCoroutine(function () use ($pool, &$connections, &$seen): void {
            $entered = new Channel(1);
            $released = new Channel(1);

            Coroutine::create(function () use ($pool, &$seen, $entered, $released): void {
                $pool->withTransaction(function () use ($pool, &$seen, $entered, $released): void {
                    $seen['owner'] = $pool->inTransaction();
                    $pool->ping();
                    $entered->push(true);
                    $released->pop();
                });
            });

            $entered->pop();
            $sibling = null;
            $siblingDone = new Channel(1);
            Coroutine::create(function () use ($pool, &$seen, &$sibling, $siblingDone): void {
                $sibling = Coroutine::getCid();
                $seen['sibling'] = $pool->inTransaction();
                $pool->ping();
                $seen['siblingNested'] = $pool->withTransaction(fn (): bool => $pool->inTransaction());
                $siblingDone->push(true);
            });
            $siblingDone->pop();
            $released->push(true);

            $pinned = $connections[0];
            $seen['siblingOnPinned'] = \in_array($sibling, \array_column($pinned->pings, 'coroutine'), true);
        });

        $this->assertSame(
            ['owner' => true, 'sibling' => false, 'siblingNested' => true, 'siblingOnPinned' => false],
            $seen,
        );
        $this->assertFalse($pool->inTransaction());
    }

    public function testACoroutineStartedInsideATransactionRunsInIt(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 2);
        $seen = [];

        $this->inCoroutine(function () use ($pool, &$seen): void {
            $pool->withTransaction(function () use ($pool, &$seen): void {
                $done = new Channel(1);
                Coroutine::create(function () use ($pool, &$seen, $done): void {
                    $seen['child'] = $pool->inTransaction();
                    $done->push(true);
                });
                $done->pop();
            });

            $seen['after'] = $pool->inTransaction();
        });

        $this->assertSame(['child' => true, 'after' => false], $seen);
    }

    public function testCoroutinesOnThePinnedConnectionKeepTheirOwnTenant(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 1);

        $this->inCoroutine(function () use ($pool, &$connections): void {
            $pool->withTenant(self::TENANT, function () use ($pool, &$connections): void {
                $pool->withTransaction(function () use ($pool, &$connections): void {
                    $paused = new Channel(1);
                    $resumed = new Channel(1);
                    $done = new Channel(1);

                    $connections[0]->pauseNextPing(static function () use ($paused, $resumed): void {
                        $paused->push(true);
                        $resumed->pop();
                    });

                    Coroutine::create(function () use ($pool, $done): void {
                        $pool->withTenant(self::CHILD_TENANT, fn (): bool => $pool->ping());
                        $done->push(true);
                    });

                    $paused->pop();
                    $pool->ping();
                    $resumed->push(true);
                    $done->pop();
                });
            });
        });

        $this->assertCount(1, $connections);
        $this->assertSame(
            [
                [self::TENANT, self::TENANT],
                [self::CHILD_TENANT, self::CHILD_TENANT],
            ],
            \array_map(static fn (array $ping): array => [$ping['before'], $ping['after']], $connections[0]->pings),
        );
    }

    public function testChildCoroutinesOnThePinnedConnectionKeepTheirTenantsAcrossCalls(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 1);

        $this->inCoroutine(function () use ($pool, &$connections): void {
            $pool->withTenant(self::TENANT, function () use ($pool, &$connections): void {
                $pool->withTransaction(function () use ($pool, &$connections): void {
                    $paused = new Channel(1);
                    $resumed = new Channel(1);
                    $scopedDone = new Channel(1);
                    $inheritingDone = new Channel(1);

                    $connections[0]->pauseNextPing(static function () use ($paused, $resumed): void {
                        $paused->push(true);
                        $resumed->pop();
                    });

                    Coroutine::create(function () use ($pool, $scopedDone): void {
                        $pool->withTenant(self::CHILD_TENANT, function () use ($pool): void {
                            $pool->ping();
                            $pool->ping();
                        });
                        $scopedDone->push(true);
                    });

                    $paused->pop();
                    Coroutine::create(function () use ($pool, $inheritingDone): void {
                        $pool->ping();
                        $inheritingDone->push(true);
                    });
                    $inheritingDone->pop();
                    $pool->ping();
                    $resumed->push(true);
                    $scopedDone->pop();
                    $pool->ping();
                });
            });
        });

        $this->assertCount(1, $connections);
        $this->assertSame(
            [
                [self::TENANT, self::TENANT],
                [self::TENANT, self::TENANT],
                [self::CHILD_TENANT, self::CHILD_TENANT],
                [self::CHILD_TENANT, self::CHILD_TENANT],
                [self::TENANT, self::TENANT],
            ],
            \array_map(static fn (array $ping): array => [$ping['before'], $ping['after']], $connections[0]->pings),
        );
    }

    public function testAnotherHandleOfThePoolRunsOnTheTransactionsConnection(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 1);
        $other = new Pool($pool->getPool());
        $other->setAuthorization(new Authorization());
        $seen = [];

        $this->inCoroutine(function () use ($pool, $other, &$seen): void {
            $pool->withTransaction(function () use ($other, &$seen): void {
                // One connection, held by the transaction: a second checkout would time out
                $seen['inTransaction'] = $other->inTransaction();
                $seen['ping'] = $other->ping();
            });
        });

        $this->assertSame(['inTransaction' => true, 'ping' => true], $seen);
        $this->assertCount(1, $connections);
        $this->assertCount(1, $connections[0]->pings);
    }

    public function testAFilterReadingThroughAnotherHandleWhileAnUpdateDecodesRunsOnTheTransactionsConnection(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 1);
        $other = new Pool($pool->getPool());
        $other->setAuthorization(new Authorization());
        $cache = new Cache(new None());
        $first = (new Database($pool, $cache))->setAuthorization(new Authorization())->setNamespace('pin');
        $second = (new Database($other, $cache))->setAuthorization($first->getAuthorization())->setNamespace('pin');
        $read = [];

        Database::addFilter(
            'pinnedLookup',
            fn (mixed $value): mixed => $value,
            function (mixed $value) use ($second, &$read): mixed {
                // As a decode filter that reads a key through a handle of its own
                $read[] = $second->getDocument('lookups', 'key')->getAttribute('value');

                return $value;
            },
        );

        $this->inCoroutine(function () use ($first): void {
            $first->getAuthorization()->disable();
            $first->create();
            $first->createCollection(Collection::create(id: 'lookups', attributes: [Attribute::string(key: 'value', size: 64)], permissions: [Permission::read(Role::any())]));
            $first->createCollection(Collection::create(id: 'rows', attributes: [Attribute::string(key: 'secret', size: 64, filters: ['pinnedLookup'])], permissions: [Permission::read(Role::any()), Permission::update(Role::any()), Permission::create(Role::any())]));
            $first->createDocument('lookups', new Document(['$id' => 'key', 'value' => 'found', '$permissions' => [Permission::read(Role::any())]]));
            $first->createDocument('rows', new Document(['$id' => 'row', 'secret' => 'old', '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())]]));

            // The update reads the old row inside its transaction, on the pool's only connection
            $first->updateDocument('rows', 'row', new Document(['secret' => 'new']));
        });

        $this->assertContains('found', $read);
        $this->assertCount(1, $connections);
    }

    public function testAnotherHandleInASiblingCoroutineRunsOutsideTheTransaction(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 2);
        $other = new Pool($pool->getPool());
        $other->setAuthorization(new Authorization());
        $seen = [];

        $this->inCoroutine(function () use ($pool, $other, &$connections, &$seen): void {
            $entered = new Channel(1);
            $released = new Channel(1);
            Coroutine::create(function () use ($pool, $entered, $released): void {
                $pool->withTransaction(function () use ($pool, $entered, $released): void {
                    $pool->ping();
                    $entered->push(true);
                    $released->pop();
                });
            });

            $entered->pop();
            $done = new Channel(1);
            $sibling = null;
            Coroutine::create(function () use ($other, &$seen, &$sibling, $done): void {
                $sibling = Coroutine::getCid();
                $seen['inTransaction'] = $other->inTransaction();
                $other->ping();
                $done->push(true);
            });
            $done->pop();
            $released->push(true);

            $seen['onPinned'] = \in_array($sibling, \array_column($connections[0]->pings, 'coroutine'), true);
        });

        $this->assertSame(['inTransaction' => false, 'onPinned' => false], $seen);
    }

    public function testAnotherHandleIsUnpinnedOnceTheTransactionCommitsOrRollsBack(): void
    {
        /** @var list<PingRecordingMemory> $connections */
        $connections = [];
        $pool = $this->pool($connections, 1);
        $other = new Pool($pool->getPool());
        $other->setAuthorization(new Authorization());
        $seen = [];

        $this->inCoroutine(function () use ($pool, $other, &$seen): void {
            $pool->withTransaction(fn (): bool => $other->ping());
            $seen['afterCommit'] = $other->inTransaction();

            try {
                $pool->withTransaction(function () use ($other): void {
                    $other->ping();
                    throw new \RuntimeException('rolled back');
                });
            } catch (\RuntimeException) {
            }
            $seen['afterRollback'] = $other->inTransaction();
            $seen['ping'] = $other->ping();
        });

        $this->assertSame(['afterCommit' => false, 'afterRollback' => false, 'ping' => true], $seen);
    }

    /**
     * @param  list<PingRecordingMemory>  $connections
     */
    private function pool(array &$connections, int $size): Pool
    {
        $pool = new Pool(new UtopiaPool(new Stack(), 'memory', $size, function () use (&$connections): PingRecordingMemory {
            $connection = new PingRecordingMemory();
            $connections[] = $connection;

            return $connection;
        }, timeout: 0.0));
        $pool->setAuthorization(new Authorization());

        return $pool;
    }

    private function inCoroutine(Closure $test): void
    {
        $hookFlags = Runtime::getHookFlags();

        try {
            run($test);
        } finally {
            Runtime::setHookFlags($hookFlags);
        }
    }
}
