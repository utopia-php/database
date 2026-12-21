<?php

namespace Tests\Unit;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Utopia\Cache\Adapter\Memory as MemoryCache;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Permission;
use Utopia\Database\Role;
use Utopia\Database\Validator\Authorization;

/**
 * An adapter with no transactions, as a standalone MongoDB server is, keeps what each write committed when a later
 * write of the same bulk update fails.
 */
final class BulkUpdateWithoutTransactionTest extends TestCase
{
    /**
     * @var array<string, array{encode: callable, decode: callable, signature: string}>
     */
    private array $filters = [];

    private bool $defaults = false;

    #[\Override]
    protected function setUp(): void
    {
        $this->filters = FilterRegistry::filters();
        $this->defaults = FilterRegistry::defaultsRegistered();
    }

    #[\Override]
    protected function tearDown(): void
    {
        FilterRegistry::restore($this->filters, $this->defaults);
    }

    public static function failures(): \Iterator
    {
        yield 'a later write fails, storing nothing' => ['b', false];
        // A write can throw after storing its document, as Redis stores one before its permission indexes:
        // the first write, so no write before it retires the cache
        yield 'the first write fails after storing its document' => ['a', true];
    }

    #[DataProvider('failures')]
    public function testAFailedEncryptedBulkUpdateLeavesNoDocumentHalfWritten(string $failing, bool $storesFirst): void
    {
        $adapter = new class () extends Memory {
            public string $failing = '';

            public bool $storesFirst = false;

            #[\Override]
            public function withTransaction(callable $callback): mixed
            {
                return $callback();
            }

            #[\Override]
            public function updateDocuments(Document $collection, Document $updates, array $documents, array $skipPermissions = []): int
            {
                foreach ($documents as $document) {
                    if ($document->getId() === $this->failing && $updates->offsetExists('secret')) {
                        if ($this->storesFirst) {
                            parent::updateDocuments($collection, $updates, $documents, $skipPermissions);
                        }

                        throw new RuntimeException('write failed');
                    }
                }

                return parent::updateDocuments($collection, $updates, $documents, $skipPermissions);
            }
        };
        $adapter->failing = $failing;
        $adapter->storesFirst = $storesFirst;

        $database = new Database($adapter, new Cache(new MemoryCache()));
        $database
            ->setDatabase('standalone')
            ->setNamespace('standalone_'.\uniqid())
            ->setAuthorization(new Authorization());
        $database->getAuthorization()->addRole(Role::any()->toString());
        $database->create();

        Database::addFilter(
            'encrypt',
            fn (mixed $value, Document $document): string => (\is_scalar($value) ? (string) $value : '').'@'.$document->getId(),
            fn (mixed $value): mixed => $value,
        );

        $database->createCollection(Collection::create(id: 'secrets', attributes: [
            Attribute::string(key: 'secret', size: 100, filters: ['encrypt']),
            Attribute::string(key: 'name', size: 100),
        ], permissions: [
            Permission::read(Role::any()),
            Permission::create(Role::any()),
            Permission::update(Role::any()),
        ]));
        foreach (['a', 'b'] as $id) {
            $database->createDocument('secrets', new Document(['$id' => $id, 'secret' => 'before', 'name' => 'before']));
        }

        // Cached before the update, so a read after it is stale unless the update retires it
        foreach (['a', 'b'] as $id) {
            $database->getDocument('secrets', $id);
        }

        try {
            $database->updateDocuments('secrets', new Document(['secret' => 'after', 'name' => 'after']));
            $this->fail('The write of '.$failing.' was meant to fail');
        } catch (RuntimeException $e) {
            $this->assertSame('write failed', $e->getMessage());
        }

        // Each document holds the update whole or not at all, and a read returns what is stored
        foreach (['a', 'b'] as $id) {
            $stored = $database->getAuthorization()->skip(fn (): Document => $database->silent(fn (): Document => $database->getAdapter()->getDocument($database->getCollection('secrets'), $id)));
            $written = $stored->getAttribute('name') === 'after';
            $this->assertSame($written ? 'after@'.$id : 'before@'.$id, $stored->getAttribute('secret'), 'Document '.$id.' is half written');
            $this->assertSame($stored->getAttribute('name'), $database->getDocument('secrets', $id)->getAttribute('name'), 'Document '.$id.' is read from a stale cache');
        }
        $this->assertSame('after', $database->getDocument('secrets', 'a')->getAttribute('name'));
    }
}
