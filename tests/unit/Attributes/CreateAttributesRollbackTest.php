<?php

namespace Tests\Unit\Attributes;

use PDOException;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Tests\Unit\Support\StderrCapture;
use TypeError;
use Utopia\Cache\Adapter\Memory as MemoryCache;
use Utopia\Cache\Cache;
use Utopia\Database\Adapter\Memory;
use Utopia\Database\Attribute;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Index;

final class CreateAttributesRollbackTest extends TestCase
{
    private const string COLLECTION = 'profiles';

    private const string PREFIX = 'Failed to persist metadata after retries and cleanup encountered errors for attributes creation: ';

    private ?RuntimeException $metadataFailure = null;

    /**
     * @var list<string>
     */
    private array $lockedColumns = [];

    /**
     * @var list<string>
     */
    private array $dropped = [];

    private bool $driverErrors = false;

    private ?TypeError $dropError = null;

    private ?string $deletedColumn = null;

    private ?RuntimeException $recreateFailure = null;

    /**
     * @var list<array{string, list<string>}>
     */
    private array $createdIndexes = [];

    public function testCleanupErrorsForEveryColumnThatCouldNotBeDroppedFollowTheMetadataError(): void
    {
        $database = $this->database();
        $this->lockedColumns = ['nick', 'bio'];
        $this->metadataFailure = new RuntimeException('metadata store is read-only');

        $thrown = null;
        $stderr = StderrCapture::during(function () use ($database, &$thrown): void {
            try {
                $database->createAttributes(self::COLLECTION, $this->attributes('title', 'nick', 'bio'));
            } catch (DatabaseException $error) {
                $thrown = $error;
            }
        });

        $this->assertInstanceOf(DatabaseException::class, $thrown);
        $this->assertSame(
            self::PREFIX."metadata store is read-only | Cleanup errors: Column 'nick' is locked, Column 'bio' is locked",
            $thrown->getMessage()
        );
        $this->assertSame($this->metadataFailure, $thrown->getPrevious());
        $this->assertSame(['title'], $this->dropped, 'the column that could be dropped is rolled back');
        $this->assertStringContainsString("Failed to cleanup attribute 'nick' after 3 attempts: Column 'nick' is locked", $stderr);
        $this->assertStringContainsString("Failed to cleanup attribute 'bio' after 3 attempts: Column 'bio' is locked", $stderr);
        $this->assertStringNotContainsString("'title'", $stderr);
        $this->assertSame([], $this->storedKeys($database));
    }

    public function testACleanRollbackReportsOnlyTheMetadataErrorAndLetsTheCreateBeRetried(): void
    {
        $database = $this->database();
        $this->metadataFailure = new RuntimeException('metadata store is read-only');

        $thrown = null;
        $stderr = StderrCapture::during(function () use ($database, &$thrown): void {
            try {
                $database->createAttributes(self::COLLECTION, $this->attributes('title', 'nick'));
            } catch (DatabaseException $error) {
                $thrown = $error;
            }
        });

        $this->assertInstanceOf(DatabaseException::class, $thrown);
        $this->assertSame('Failed to persist metadata after retries for attributes creation: metadata store is read-only', $thrown->getMessage());
        $this->assertSame($this->metadataFailure, $thrown->getPrevious());
        $this->assertSame(['title', 'nick'], $this->dropped);
        $this->assertSame('', $stderr);
        $this->assertSame([], $this->storedKeys($database));

        $this->metadataFailure = null;
        $created = $database->createAttributes(self::COLLECTION, $this->attributes('title', 'nick'));
        $this->assertSame(['title', 'nick'], \array_map(static fn (Attribute $attribute): string => $attribute->key, $created));
        $this->assertSame(['title', 'nick'], $this->storedKeys($database));
    }

    public function testADriverErrorWhileDroppingAColumnIsCollectedAndTheRemainingColumnsAreStillDropped(): void
    {
        $database = $this->database();
        $this->lockedColumns = ['nick'];
        $this->driverErrors = true;
        $this->metadataFailure = new RuntimeException('metadata store is read-only');

        $thrown = null;
        StderrCapture::during(function () use ($database, &$thrown): void {
            try {
                $database->createAttributes(self::COLLECTION, $this->attributes('nick', 'title'));
            } catch (\Throwable $error) {
                $thrown = $error;
            }
        });

        $this->assertInstanceOf(DatabaseException::class, $thrown);
        $this->assertSame(self::PREFIX."metadata store is read-only | Cleanup errors: SQLSTATE[55P03]: lock not available on 'nick'", $thrown->getMessage());
        $this->assertSame($this->metadataFailure, $thrown->getPrevious());
        $this->assertSame(['title'], $this->dropped, 'the columns after the failing one are still dropped');
        $this->assertSame([], $this->storedKeys($database));
    }

    public function testAnErrorWhileDroppingAColumnEscapesTheRollbackUnchanged(): void
    {
        $database = $this->database();
        $this->lockedColumns = ['nick'];
        $this->dropError = new TypeError('deleteAttribute(): Argument #2 ($id) must be of type string');
        $this->metadataFailure = new RuntimeException('metadata store is read-only');

        $thrown = null;
        StderrCapture::during(function () use ($database, &$thrown): void {
            try {
                $database->createAttributes(self::COLLECTION, $this->attributes('nick', 'title'));
            } catch (\Throwable $error) {
                $thrown = $error;
            }
        });

        $this->assertSame($this->dropError, $thrown, 'a programming error in the rollback is not folded into the metadata failure');
    }

    public function testAColumnTheDeleteRollbackCannotRecreateIsReportedAndItsIndexesAreStillRestored(): void
    {
        $database = $this->database();
        $database->createAttributes(self::COLLECTION, $this->attributes('title', 'nick'));
        $database->createIndex(self::COLLECTION, Index::key(key: 'pair', attributes: ['title', 'nick']));
        $this->metadataFailure = new RuntimeException('metadata store is read-only');
        $this->deletedColumn = 'nick';
        $this->recreateFailure = new RuntimeException("Column 'nick' cannot be recreated");
        $this->createdIndexes = [];

        try {
            $database->deleteAttribute(self::COLLECTION, 'nick');
            $this->fail('a failed metadata write must fail the delete');
        } catch (DatabaseException $error) {
            $this->assertSame("Failed to persist metadata after retries for attribute deletion 'nick': metadata store is read-only | Cleanup error: Column 'nick' cannot be recreated", $error->getMessage());
            $this->assertSame($this->metadataFailure, $error->getPrevious());
        }

        $this->assertSame(['title', 'nick'], $this->storedKeys($database));
        $this->assertSame(['title', 'nick'], $database->getCollection(self::COLLECTION)->indexes()[0]->attributes, 'the index is restored though the column is not');
        $this->assertSame([['pair', ['title']], ['pair', ['title', 'nick']]], $this->createdIndexes, 'the delete shrinks the engine index and the rollback rebuilds it on both columns');
    }

    /**
     * @return list<Attribute>
     */
    private function attributes(string ...$keys): array
    {
        return \array_values(\array_map(static fn (string $key): Attribute => Attribute::string(key: $key, size: 32), $keys));
    }

    /**
     * @return list<string>
     */
    private function storedKeys(Database $database): array
    {
        return \array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            $database->getCollection(self::COLLECTION)->attributes()
        );
    }

    private function database(): Database
    {
        $database = new Database($this->adapter(), new Cache(new MemoryCache()));
        $database->setDatabase('rollback')->setNamespace('rollback_'.\uniqid());
        $database->create();
        $database->createCollection(Collection::create(id: self::COLLECTION));

        return $database;
    }

    private function adapter(): Memory
    {
        $metadataFailure = fn (Document $document): ?RuntimeException => $this->deletedColumn === null
            || ! \in_array($this->deletedColumn, \array_map(static fn (Attribute $attribute): string => $attribute->key, Collection::fromDocument($document)->attributes()), true)
                ? $this->metadataFailure
                : null;
        $recreateFailure = fn (): ?RuntimeException => $this->recreateFailure;
        $createIndex = function (Index $index): void {
            $this->createdIndexes[] = [$index->key, $index->attributes];
        };
        $drop = function (string $id): void {
            if (\in_array($id, $this->lockedColumns, true)) {
                throw $this->dropError ?? ($this->driverErrors
                    ? new PDOException("SQLSTATE[55P03]: lock not available on '{$id}'")
                    : new DatabaseException("Column '{$id}' is locked"));
            }

            $this->dropped[] = $id;
        };

        return new class ($metadataFailure, $drop, $recreateFailure, $createIndex) extends Memory {
            public function __construct(private readonly \Closure $metadataFailure, private readonly \Closure $drop, private readonly \Closure $recreateFailure, private readonly \Closure $createIndex)
            {
                parent::__construct();
            }

            #[\Override]
            public function updateDocument(Document $collection, string $id, Document $document, bool $skipPermissions): Document
            {
                $failure = ($this->metadataFailure)($document);
                if ($failure instanceof RuntimeException && $collection->getId() === Database::METADATA) {
                    throw $failure;
                }

                return parent::updateDocument($collection, $id, $document, $skipPermissions);
            }

            #[\Override]
            public function deleteAttribute(string $collection, string $id): bool
            {
                ($this->drop)($id);

                return parent::deleteAttribute($collection, $id);
            }

            #[\Override]
            public function createAttribute(string $collection, Attribute $attribute): bool
            {
                $failure = ($this->recreateFailure)();
                if ($failure instanceof RuntimeException) {
                    throw $failure;
                }

                return parent::createAttribute($collection, $attribute);
            }

            #[\Override]
            public function createIndex(string $collection, Index $index, array $indexAttributeTypes = [], array $collation = []): bool
            {
                ($this->createIndex)($index);

                return parent::createIndex($collection, $index, $indexAttributeTypes, $collation);
            }
        };
    }
}
