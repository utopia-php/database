<?php

namespace Utopia\Database\Trait;

use Closure;
use DateTime as PhpDateTime;
use Exception;
use Generator;
use Throwable;
use Utopia\Console;
use Utopia\Database\Adapter;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Adapter\ReadWritePool;
use Utopia\Database\Aggregation;
use Utopia\Database\Attribute;
use Utopia\Database\Cache\Epoch;
use Utopia\Database\Cache\Mutation;
use Utopia\Database\Cache\Repeater;
use Utopia\Database\Cache\Scope;
use Utopia\Database\Cache\Stored;
use Utopia\Database\Cache\Unpurged;
use Utopia\Database\Capability;
use Utopia\Database\Change;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\DateTime;
use Utopia\Database\Document;
use Utopia\Database\Event;
use Utopia\Database\Exception as DatabaseException;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Collision as CollisionException;
use Utopia\Database\Exception\Conflict as ConflictException;
use Utopia\Database\Exception\Contention as ContentionException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Identifier as IdentifierException;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Order as OrderException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Exception\Relationship as RelationshipException;
use Utopia\Database\Exception\Restricted as RestrictedException;
use Utopia\Database\Exception\Schema as SchemaException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Exception\Timeout as TimeoutException;
use Utopia\Database\Exception\Type as TypeException;
use Utopia\Database\Hook\Lifecycle;
use Utopia\Database\Hook\Preparation;
use Utopia\Database\Hook\Queries;
use Utopia\Database\Id;
use Utopia\Database\Operator;
use Utopia\Database\OperatorType;
use Utopia\Database\ParsedQuery;
use Utopia\Database\PermissionType;
use Utopia\Database\Preimage;
use Utopia\Database\Query;
use Utopia\Database\RelationshipSide;
use Utopia\Database\RelationshipType;
use Utopia\Database\Rounding;
use Utopia\Database\Validator\Authorization\Input;
use Utopia\Database\Validator\BigInt;
use Utopia\Database\Validator\PartialStructure;
use Utopia\Database\Validator\Permissions;
use Utopia\Database\Validator\Queries\Base;
use Utopia\Database\Validator\Queries\Document as DocumentValidator;
use Utopia\Database\Validator\Queries\Documents as DocumentsValidator;
use Utopia\Database\Validator\Queries\Narrow;
use Utopia\Database\Validator\Query\Aggregate;
use Utopia\Database\Validator\Query\Join as JoinValidator;
use Utopia\Database\Validator\Query\Joined\Collection as JoinedCollection;
use Utopia\Database\Validator\Query\Select as SelectValidator;
use Utopia\Database\Validator\Structure;
use Utopia\Database\Validator\UID;
use Utopia\Query\CursorDirection;
use Utopia\Query\Method;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\ColumnType;
use Utopia\Query\Schema\IndexType;
use Utopia\Validator\Range;
use WeakMap;

trait Documents
{
    private const array FLOATING_AGGREGATES = [
        Method::Sum,
        Method::Avg,
        Method::Stddev,
        Method::StddevPop,
        Method::StddevSamp,
        Method::Variance,
        Method::VarPop,
        Method::VarSamp,
    ];

    private const array UNCOMPARABLE_TYPES = [
        ColumnType::Json,
        ColumnType::Object,
        ColumnType::Point,
        ColumnType::Linestring,
        ColumnType::Polygon,
        ColumnType::Vector,
    ];

    private const int DOCUMENT_CACHE_RECHECK = 60;

    private const string DOCUMENT_CACHE_EPOCH = 'epoch';

    private const string DOCUMENT_CACHE_FIELD = 'field';

    private const string DOCUMENT_CACHE_VALUE = 'document';

    private const string DOCUMENT_CACHE_STORED = 'stored';

    private const string DOCUMENT_CACHE_STORED_PREFIX = 'encrypted:';

    private const string DOCUMENT_CACHE_COLLECTION_EPOCH = 'collectionEpoch';

    private const string DOCUMENT_CACHE_BLOCKED_AT = 'blockedAt';

    private const string DOCUMENT_CACHE_CHECKED_AT = 'checkedAt';

    private const int EMBEDDING_LIMIT = 1024;

    /** @var array<string, true> Ids of collections seen to embed encrypted values, so a read asks for their field first. */
    protected static array $embedding = [];

    private int $cacheWriterTimeout = Scope::WRITER_TIMEOUT;

    /** @var array<int, array<string, string>> Definition keys of the collections the open invalidation scope wrote, by coroutine id and collection key. */
    private array $documentCacheDefinitions = [];

    /** @var array<string, array{source: array<string, mixed>, model: Document}> The model built from each definition's cached copy, by its cache key. */
    private static array $definitionModels = [];

    private const int DEFINITION_MODELS_LIMIT = 256;

    /** @var WeakMap<Document, string>|null The document-cache epoch each collection definition was read with, until the definition is let go. */
    private static ?WeakMap $collectionCacheEpochs = null;

    /**
     * Seconds after which an invalidation that has not finished is treated as abandoned (a worker killed
     * mid-transaction): readers stop waiting for it, and the next write re-enables the collection's cache.
     */
    public function setCacheWriterTimeout(int $seconds): static
    {
        $this->cacheWriterTimeout = \max(0, $seconds);

        return $this;
    }

    private function getNumericResult(Attribute $attribute, mixed $current, int|float|string $value, bool $increase): int|float|string
    {
        $current ??= 0;

        if ($attribute->isInteger()) {
            if (! $attribute->signed
                && $attribute->type === ColumnType::BigInteger
                && ! $this->adapter->supports(Capability::UnsignedBigInt)) {
                throw new TypeException('Unsigned 64-bit arithmetic is not supported by this adapter.');
            }
            if (! \is_int($current) && (! \is_string($current) || ! BigInt::isIntegerString($current))) {
                throw new TypeException('Attribute value must be an integer.');
            }
            if (! \is_int($value) && (! \is_string($value) || ! BigInt::isIntegerString($value))) {
                throw new TypeException('Change value must be an integer.');
            }

            $result = $increase
                ? BigInt::add($current, $value)
                : BigInt::subtract($current, $value);
            $bounds = $attribute->bounds();
            if ($bounds === null) {
                throw new TypeException('Attribute value must be numeric.');
            }
            if (BigInt::compare($result, $bounds->max) > 0) {
                throw new LimitException('Attribute value exceeds maximum limit: '.$bounds->max);
            }
            if (BigInt::compare($result, $bounds->min) < 0) {
                throw new LimitException('Attribute value exceeds minimum limit: '.$bounds->min);
            }

            return $result;
        }

        if (! \is_numeric($current)) {
            throw new TypeException('Attribute value must be numeric.');
        }

        $current = $this->getNativeNumber($current);
        $value = $this->getNativeNumber($value);
        $bounds = $attribute->bounds();

        if ($bounds === null || (\is_float($current) && ! \is_finite($current))) {
            throw new TypeException('Attribute value must be a finite numeric value.');
        }
        $maximum = $this->getNativeNumber($bounds->max);
        $minimum = $this->getNativeNumber($bounds->min);

        if ($current > $maximum) {
            throw new LimitException('Attribute value exceeds maximum limit: '.$maximum);
        }

        if ($current < $minimum) {
            throw new LimitException('Attribute value exceeds minimum limit: '.$minimum);
        }

        $overflows = $increase
            ? ($value > 0 && $current > $maximum - $value)
            : ($value < 0 && $current > $maximum + $value);
        if ($overflows) {
            throw new LimitException('Attribute value exceeds maximum limit: '.$maximum);
        }

        $underflows = $increase
            ? ($value < 0 && $current < $minimum - $value)
            : ($value > 0 && $current < $minimum + $value);
        if ($underflows) {
            throw new LimitException('Attribute value exceeds minimum limit: '.$minimum);
        }

        $result = $increase ? $current + $value : $current - $value;
        if (\is_float($result) && ! \is_finite($result)) {
            throw new TypeException('Attribute value must be a finite numeric value.');
        }

        return $result;
    }

    private function getNativeNumber(int|float|string $value): int|float
    {
        if (\is_int($value) || \is_float($value)) {
            return $value;
        }
        if (! \is_numeric($value)) {
            throw new TypeException('Value must be numeric.');
        }

        return \str_contains(\strtolower($value), '.') || \str_contains(\strtolower($value), 'e')
            ? (float) $value
            : (int) $value;
    }

    private function declaredAttribute(Collection $collection, string $key): ?Attribute
    {
        foreach ($collection->attributes() as $attribute) {
            if ($attribute->key === $key) {
                return $attribute;
            }
        }

        return null;
    }

    /**
     * @return list<Attribute>
     */
    private static function relationshipAttributes(Collection $collection): array
    {
        $relationships = [];
        foreach ($collection->attributes() as $attribute) {
            if ($attribute->relationship !== null) {
                $relationships[] = $attribute;
            }
        }

        return $relationships;
    }

    /**
     * The single-valued numeric attribute an increase or decrease changes; null when the adapter does not define
     * attributes.
     *
     * @throws NotFoundException
     * @throws TypeException
     */
    private function numericAttribute(Collection $collection, string $key): ?Attribute
    {
        if (! $this->adapter->supports(Capability::DefinedAttributes)) {
            return null;
        }

        $attribute = $this->declaredAttribute($collection, $key);
        if ($attribute === null) {
            throw new NotFoundException('Attribute not found');
        }

        if (! $attribute->isNumeric() || $attribute->array) {
            throw new TypeException('Attribute must be an integer or float and can not be an array.');
        }

        return $attribute;
    }

    /**
     * The lower of the maximum an increase is given and the maximum the attribute's format holds it to.
     */
    private function tighterMaximum(int|float|string|null $max, ?Attribute $attribute): int|float|string|null
    {
        $limit = $this->formatRange($attribute)?->getMax();
        if ($limit === null || (\is_float($limit) && ! \is_finite($limit))) {
            return $max;
        }

        if ($this->isDeclaredInteger($attribute)) {
            $limit = $this->integerBound(Rounding::Floor->round($limit), 'Max');

            return $max === null || BigInt::compare($limit, $max) < 0 ? $limit : $max;
        }

        return $max === null || $limit < $this->getNativeNumber($max) ? $limit : $max;
    }

    /**
     * The higher of the minimum a decrease is given and the minimum the attribute's format holds it to.
     */
    private function tighterMinimum(int|float|string|null $min, ?Attribute $attribute): int|float|string|null
    {
        $limit = $this->formatRange($attribute)?->getMin();
        if ($limit === null || (\is_float($limit) && ! \is_finite($limit))) {
            return $min;
        }

        if ($this->isDeclaredInteger($attribute)) {
            $limit = $this->integerBound(Rounding::Ceil->round($limit), 'Min');

            return $min === null || BigInt::compare($limit, $min) > 0 ? $limit : $min;
        }

        return $min === null || $limit > $this->getNativeNumber($min) ? $limit : $min;
    }

    /**
     * The range an attribute's format holds its values to, when its format validator is a Range, as the
     * `intRange`, `bigintRange` and `floatRange` formats Appwrite registers are.
     */
    private function formatRange(?Attribute $attribute): ?Range
    {
        $format = $attribute?->format;
        if ($attribute === null || $format === null || ! Structure::hasFormat($format->name, $attribute->type)) {
            return null;
        }

        $validator = Structure::getFormat($format->name, $attribute->type)['callback']($attribute->toDocument()->getArrayCopy());

        return $validator instanceof Range ? $validator : null;
    }

    private function isDeclaredInteger(?Attribute $attribute): bool
    {
        return $attribute !== null && ! $attribute->array && $attribute->isInteger();
    }

    private function assertIntegerChange(int|float|string $value): void
    {
        if (! \is_int($value) && (! \is_string($value) || ! BigInt::isIntegerString($value))) {
            throw new TypeException('Change value must be an integer.');
        }
    }

    private function integerBound(int|float|string $bound, string $name): int|string
    {
        return BigInt::integralValue($bound) ?? throw new TypeException($name.' must be an integer.');
    }

    /**
     * @return list<string> The attributes whose fractional change rounds to nothing
     */
    private function roundOperators(Collection $collection, Document $document): array
    {
        $unchanged = [];
        foreach ($collection->attributes() as $attribute) {
            $operator = $document->getAttribute($attribute->key);
            if (! $operator instanceof Operator || ! $this->isDeclaredInteger($attribute)) {
                continue;
            }

            $limitRounding = match ($operator->getMethod()) {
                OperatorType::Increment => Rounding::Floor,
                OperatorType::Decrement => Rounding::Ceil,
                default => null,
            };
            if ($limitRounding === null) {
                continue;
            }

            $values = $operator->getValues();
            if (\array_key_exists(0, $values)) {
                $amount = Rounding::HalfAwayFromZero->round($values[0]);
                if ($amount === 0 && $amount !== $values[0]) {
                    $unchanged[] = $attribute->key;
                }
                $values[0] = $amount;
            }
            if (isset($values[1])) {
                $values[1] = $limitRounding->round($values[1]);
            }
            $document->setAttribute($attribute->key, (clone $operator)->setValues($values));
        }

        return $unchanged;
    }

    /**
     * @param  list<string>  $keys
     */
    private static function keepStored(Document $document, Document $stored, array $keys): void
    {
        foreach ($keys as $key) {
            if ($stored->offsetExists($key)) {
                $document->setAttribute($key, $stored->getAttribute($key));
            } else {
                $document->removeAttribute($key);
            }
        }
    }

    /**
     * The stored values of the attributes $stored could not decode and $document leaves as they were read. Encoding
     * what was read in their place would lose them.
     *
     * @return array<string, mixed>
     */
    private static function undecoded(Document $document, Document $stored): array
    {
        return \array_filter(
            $stored->getUndecoded(),
            static fn (string $key): bool => self::isAsRead($document, $stored, $key),
            ARRAY_FILTER_USE_KEY,
        );
    }

    /**
     * Whether $document has the value of $key that $stored was read with. A document changes the items with an ID it is
     * constructed with, so both are constructed again before they are compared.
     */
    private static function isAsRead(Document $document, Document $stored, string $key): bool
    {
        return self::valuesEqual(
            (new Document($document->only([$key])))->getArrayCopy(),
            (new Document($stored->only([$key])))->getArrayCopy(),
        );
    }

    /**
     * Cached validator instances keyed by context and a
     * stable schema/authorization fingerprint.
     *
     * Building DocumentsValidator deep-copies every collection attribute via
     * Attribute::getArrayCopy(), which is expensive on the find/count/sum
     * hot path. The composite key keeps the cache coherent when the same
     * Database instance is reused across namespaces, tenants, or with a
     * different max-query-values cap. Fresh collection metadata contributes
     * a stable schema and authorization fingerprint to each key.
     *
     * @var array<string, DocumentsValidator>
     */
    private array $documentsValidatorCache = [];

    private const int DOCUMENTS_VALIDATOR_CACHE_LIMIT = 256;

    private const int CREATE_RETRIES = 2;

    private const int DEADLOCK_RETRIES = 2;

    /**
     * 40001 is a deadlock on MySQL and MariaDB and a serialization failure on PostgreSQL, whose deadlock is 40P01.
     */
    private const array DEADLOCK_STATES = ['40001', '40P01'];

    /**
     * MariaDB turns a list of 1,000 values or more into a join, which can lock rows the list does not name.
     */
    private const int LOCK_BATCH_SIZE = 500;

    /** @var array<string, Aggregate> Aggregate validators of sums of declared attributes, by collection schema. */
    private array $sumValidatorCache = [];

    /**
     * Return a DocumentsValidator for the given collection, building it on
     * first request and caching the instance for subsequent calls. The cache
     * is purged when the collection's schema changes. Queries that join other
     * collections get a fresh validator every time: the cache key describes
     * only this collection, never the joined ones.
     *
     * @param  array<Document>  $joinedCollections
     */
    protected function getDocumentsValidator(Document $collection, array $joinedCollections = []): DocumentsValidator
    {
        if ($joinedCollections !== []) {
            return $this->createDocumentsValidator($collection);
        }

        $key = $this->documentsValidatorCacheKey($collection);

        if (isset($this->documentsValidatorCache[$key])) {
            return $this->documentsValidatorCache[$key];
        }

        $validator = $this->createDocumentsValidator($collection);

        if (\count($this->documentsValidatorCache) >= self::DOCUMENTS_VALIDATOR_CACHE_LIMIT) {
            $this->documentsValidatorCache = [];
        }
        $this->documentsValidatorCache[$key] = $validator;

        return $validator;
    }

    /**
     * The validator of a query list. A narrow list, of plain filters, limits, offsets, cursors and
     * orders on the collection's own top-level attributes, is checked by those validators built
     * from only the attributes it names, from the collection as it is passed; any other list by the
     * collection's documents validator. Both accept the same narrow lists with the same messages.
     *
     * @param  array<mixed>  $queries
     * @param  array<Document>  $joinedCollections
     */
    protected function getQueriesValidator(Document $collection, array $queries, array $joinedCollections = []): Base
    {
        if ($joinedCollections === [] && Narrow::accepts($queries)) {
            $narrow = Narrow::of(
                $queries,
                Collection::fromDocument($collection)->attributes(),
                $this->profile(),
                $this->maxQueryValues,
            );

            if ($narrow !== null) {
                return $narrow;
            }
        }

        return $this->getDocumentsValidator($collection, $joinedCollections);
    }

    protected function createDocumentsValidator(Document $collection): DocumentsValidator
    {
        $definition = Collection::fromDocument($collection);

        return new DocumentsValidator($definition->attributes(), $definition->indexes(), $this->profile(), $this->maxQueryValues);
    }

    /**
     * Build the composite cache key for the DocumentsValidator cache. Scoping
     * by namespace + tenant + max-query-values keeps two collections that share
     * an id (different tenant schemas, different namespace prefixes, different
     * per-request limits) from aliasing onto the same validator; a new profile
     * empties the cache.
     */
    private function documentsValidatorCacheKey(Document $collection): string
    {
        return $this->getCollectionMetadataCacheKey($collection->getId()).'::'.$this->maxQueryValues.'::'.Collection::fromDocument($collection)->fingerprint();
    }

    /**
     * @param  array<mixed>  $queries
     *
     * @throws QueryException
     */
    private function rejectJoins(array $queries, string $message): void
    {
        foreach ($queries as $query) {
            if ($query instanceof Query && $query->getMethod()->isJoin()) {
                throw new QueryException($message);
            }
        }
    }

    /**
     * @param  array<Document>  $documents
     * @param  array<Query>  $selections
     * @return array<Document>
     *
     * @throws DatabaseException
     */
    protected function refetchDocuments(Document $collection, array $documents, array $selections = []): array
    {
        if (empty($documents)) {
            return $documents;
        }

        $sequences = \array_map(function (Document $document): string {
            $sequence = $document->getSequence();
            if ($sequence === null) {
                throw new DatabaseException('Cannot refetch document without a $sequence: '.$document->getId());
            }

            return $sequence;
        }, $documents);

        $refetchedMap = [];
        foreach (\array_chunk($sequences, \max(1, $this->maxQueryValues)) as $chunk) {
            $refetched = $this->getAuthorization()->skip(fn () => $this->silent(
                fn () => $this->skipQueryHooks(fn () => $this->find(
                    $collection->getId(),
                    \array_merge([
                        Query::equal(Document::SEQUENCE, $chunk),
                        Query::limit(\count($chunk)),
                    ], $selections)
                ))
            ));

            foreach ($refetched as $document) {
                $sequence = $document->getSequence();
                if ($sequence === null) {
                    throw new DatabaseException('Cannot index refetched document without a $sequence: '.$document->getId());
                }

                $refetchedMap[$sequence] = $document;
            }
        }

        $result = [];
        foreach ($documents as $index => $document) {
            $result[$index] = $refetchedMap[$sequences[$index]] ?? $document;
        }

        return $result;
    }

    /**
     * @param  string  $collection  The collection identifier
     * @param  string  $id  The document identifier
     * @param  array<Query>  $queries  Optional select/filter queries
     * @param  bool  $forUpdate  Whether to lock the document for update
     * @return Document The document, or an empty Document if not found
     *
     * @throws DatabaseException
     * @throws QueryException
     */
    public function getDocument(string $collection, string $id, array $queries = [], bool $forUpdate = false): Document
    {
        if (empty($collection)) {
            throw new NotFoundException('Collection not found');
        }

        if (empty($id)) {
            return $this->newDocument($collection, []);
        }

        $definition = $collection === self::METADATA && ($this->decorators === [] || $this->areEventsSilenced())
            ? self::sharedDefinition()
            : $this->silent(fn () => $this->getCollection($collection));

        return $this->readDocument($definition, $id, $this->rewriteQueries(Event::DocumentRead, $definition, $queries), $forUpdate);
    }

    /**
     * Queue a pre-image for the {@see Hook\Preimages} hooks, to be given once the outermost transaction of the write
     * that is running has committed. Nothing is copied or queued without a hook, outside a write, or for
     * {@see self::METADATA}. The pre-image carries the adapter's tenant, so a tenant-per-document caller runs this
     * under the document's tenant.
     *
     * @param  Document|null  $before  The adapter's row, which is copied; null when none was stored
     */
    private function capturePreimage(Document $collection, string $id, ?Document $before, int|string|null $sequence = null): void
    {
        if ($this->preimageHooks === [] || $collection->getId() === self::METADATA) {
            return;
        }

        $context = $this->getEventContext();
        if (! isset($this->afterCommit[$context])) {
            return;
        }

        $collection = $collection->getId();
        $before = $before === null ? null : clone $before;
        $tenant = $this->adapter->getTenant();
        $hooks = $this->preimageHooks;

        $this->afterCommit[$context][] = static function (bool $confirmed) use ($hooks, $collection, $id, $before, $tenant, $sequence): void {
            foreach ($hooks as $hook) {
                try {
                    $hook->capture(new Preimage($collection, $id, $before === null ? null : clone $before, $tenant, $sequence, $confirmed));
                } catch (Throwable $error) {
                    Console::warning('Warning: Failed to give a pre-image to '.$hook::class.': '.$error->getMessage());
                }
            }
        };
    }

    /**
     * Orders two sequences as the adapter assigns them: an integer sequence by its value, at
     * any length, and any other, such as MongoDB's fixed-length hexadecimal ObjectIds, by its
     * characters.
     */
    private static function compareSequences(string $a, string $b): int
    {
        if (\ctype_digit($a) && \ctype_digit($b)) {
            return \strlen($a) <=> \strlen($b) ?: \strcmp($a, $b);
        }

        return \strcmp($a, $b);
    }

    /**
     * Queue the pre-images of a batch a write found before its transaction started: with a hook registered, each
     * row is read again, for update, in the transaction the caller runs this in. The rows are locked in the order of
     * their sequences, whatever order the batch was found in, so two batches over the same rows lock them alike. A
     * row gone since, or replaced by another row under its id, is not the row the batch writes, so it has no
     * pre-image.
     *
     * @param  array<Document>  $documents
     */
    private function captureBatchPreimages(Collection $collection, array $documents): void
    {
        if ($this->preimageHooks === [] || $collection->getId() === self::METADATA) {
            return;
        }

        if ($this->hasSharedTables() && $this->isTenantPerDocument()) {
            // Without its tenant a found document cannot be told from another tenant's row under the same id.
            $documents = \array_filter($documents, static fn (Document $document): bool => $document->getTenant() !== null);
        }

        \usort($documents, static fn (Document $a, Document $b): int => self::compareSequences((string) $a->getSequence(), (string) $b->getSequence()));

        foreach ($documents as $document) {
            $this->withDocumentTenant($document, function () use ($collection, $document): void {
                $row = $this->authorization->skip(
                    fn (): Document => $this->adapter->getDocument($collection, $document->getId(), [], true)
                );
                if (! $row->isEmpty() && (string) $row->getSequence() === (string) $document->getSequence()) {
                    $this->capturePreimage($collection, $document->getId(), $row);
                }
            });
        }
    }

    /**
     * getDocument() under a definition the caller already resolved, as a write locking the row it writes does: the
     * row is cast and decoded under the definition the write validates and encodes with.
     *
     * @param  array<Query>  $queries
     *
     * @throws DatabaseException
     * @throws QueryException
     */
    private function readDocument(Collection $collection, string $id, array $queries = [], bool $forUpdate = false): Document
    {
        if ($collection->getId() === self::METADATA && $id === self::METADATA) {
            return self::collectionDefinition();
        }

        if (empty($id)) {
            return $this->newDocument($collection->getId(), []);
        }

        $attributes = $collection->attributes();

        $this->checkQueryTypes($queries);
        $queries = self::resolveOneToManyJoins($collection, $queries);

        $joinedCollections = null;

        if ($this->validation()->get() && $queries !== []) {
            $joinedCollections = $this->resolveJoinedCollections($queries);
            $validator = new DocumentValidator($attributes, $this->profile(), $this->maxQueryValues);
            $validator->setJoinedCollections($joinedCollections);
            if (! $validator->isValid($queries)) {
                throw new QueryException($validator->getDescription());
            }
        }

        $relationships = self::relationshipAttributes($collection);

        $parsed = Query::groupByType($queries);
        $selects = $parsed->selections;
        $joins = $parsed->joins;

        if (! empty($joins) && ! $this->adapter->supports(Capability::Joins)) {
            throw new QueryException('Join queries are not supported by this adapter');
        }

        $this->assertJoinCount($joins);

        $joinedCollections ??= $this->resolveJoinedCollections($joins);
        $joinDocumentSecurity = [];
        $joinedByAlias = [];
        if (! empty($joins)) {
            $joinDocumentSecurity = $this->authorizeJoins($joins, PermissionType::Read, $joinedCollections);
            $joinedByAlias = $this->joinedCollectionsByAlias($joins, $joinedCollections);
            $queries = $this->convertQueries($collection, $queries, $joinedByAlias);
        }

        $outerJoinIds = $this->outerJoinIdSelections($selects, $joins, $joinedByAlias);
        if ($outerJoinIds !== []) {
            $queries[] = Query::select($outerJoinIds);
        }

        $selections = $this->validateSelections($collection, $selects);
        $nestedSelections = $this->relationshipHook?->processQueries($relationships, $queries) ?? [];

        $documentSecurity = $collection->getAttribute('documentSecurity', false);

        [$collectionKey, $documentKey, $hashKey] = $this->getCacheKeys(
            $collection->getId(),
            $id,
            $selections
        );
        $definition = $collection->getId() === self::METADATA;
        // The cache lower-cases keys; the hash key keeps the id's case, so casings an adapter tells apart keep separate fields.
        // A global collection's definition has one key for every tenant, and each tenant has its own collection epoch.
        $field = \md5($definition ? $hashKey.':'.\json_encode($this->adapter->getTenant()) : $hashKey);
        // Nothing is cached of a collection with relationships, so what those embed does not matter here.
        $encryptedField = $definition || $relationships !== [] ? $field : $this->getCacheFieldPrefix($collection).$field;
        $mayEmbed = false;
        if ($encryptedField !== $field) {
            if (isset(self::$embedding[$collection->getId()]) || Stored::profile($collection)['encrypted'] !== []) {
                $field = $encryptedField;
            } else {
                $mayEmbed = true;
            }
        }

        // Collection definitions are cacheable because every schema mutation
        // persists the definition through updateMetadata(), which writes the
        // row via the METADATA collection's own document path and therefore
        // purges that definition's slot; a cached definition is served without
        // an epoch check. Any new schema mutator must keep writing through that
        // path, or its readers will serve a stale schema.
        $inTransaction = $this->adapter->inTransaction();
        $cacheable = $this->cache->supportsVersioning()
            && ! $forUpdate
            && empty($joins)
            && ! Repeater::holds($documentKey, $collectionKey)
            && (! $inTransaction || $this->isCachedInTransaction($documentKey))
            && ! isset($this->documentCacheMutations[$this->getEventContext()][$collectionKey]);
        $epoch = $cacheable && ! $definition ? $this->getCollectionCacheEpoch($collection) : null;
        // A transaction reads its own snapshot, which can predate another writer's commit and purge.
        $fillEpoch = $inTransaction ? null : $epoch;
        $fillDefinition = $cacheable && $definition && ! $inTransaction;
        $cached = null;
        $cachedForms = [];
        $collectionEpoch = null;
        $cacheFailed = false;
        try {
            if ($cacheable && $definition) {
                $entry = $this->loadCachedDefinition($documentKey, $field);
                if ($entry !== null) {
                    $cached = $entry[self::DOCUMENT_CACHE_VALUE];
                    $collectionEpoch = $entry[self::DOCUMENT_CACHE_COLLECTION_EPOCH] ?? null;
                }
            } elseif ($epoch !== null) {
                [$cached, $cachedForms] = $this->loadCachedDocument($documentKey, $field, $epoch) ?? [null, []];
                if ($mayEmbed && ($cached === null || $this->isEncryptedInCache($collection, $cached))) {
                    [$cached, $cachedForms] = $this->loadCachedDocument($documentKey, $encryptedField, $epoch) ?? [null, []];
                    if ($cached !== null) {
                        self::rememberEmbedding($collection->getId());
                    }
                }
            }
        } catch (Exception $e) {
            $cacheFailed = true;
            Console::warning('Warning: Failed to get document from cache: '.$e->getMessage());
        }

        if (\is_array($cached) && isset($cached[self::CACHE_EMPTY_MARKER])) {
            return $this->newDocument($collection->getId(), []);
        }

        if ($cached) {
            /** @var array<string, mixed> $cached */
            $document = $definition
                ? $this->createDefinitionInstance($documentKey, $cached)
                : $this->newDocument($collection->getId(), $cached);
            $document = $this->casting($collection, $document);

            if ($collection->getId() !== self::METADATA) {

                if (! $this->authorization->isValid(new Input(PermissionType::Read, [
                    ...$collection->getPermissionsByType(PermissionType::Read),
                    ...($documentSecurity ? $document->getPermissionsByType(PermissionType::Read) : []),
                ]))) {
                    return $this->newDocument($collection->getId(), []);
                }
            }

            $this->decodeCacheForms($document, $cachedForms);

            $document = $this->decorateDocument(Event::DocumentRead, $collection, $document);

            $listeners = $this->listens(Event::DocumentRead);
            if ($listeners !== []) {
                $this->dispatch(new Event\Document\Read($collection->getId(), $document), $listeners);
            }

            if ($this->isTtlExpired($collection, $document)) {
                return $this->newDocument($collection->getId(), []);
            }

            $this->attachCollectionCacheEpoch($document, \is_string($collectionEpoch) ? $collectionEpoch : null);

            return $document;
        }

        $version = '';
        if ($fillEpoch !== null || $fillDefinition) {
            try {
                $version = $this->cache->getLease($documentKey);
            } catch (Exception $e) {
                $fillEpoch = null;
                $fillDefinition = false;
                $cacheFailed = true;
                Console::warning('Warning: Failed to get cache version: '.$e->getMessage());
            }
        }

        $transactionDefinition = $cacheable && $definition && $inTransaction && $queries === [];
        $transactionDefinitionKey = \strtolower($documentKey);
        $readInTransaction = $transactionDefinition
            ? ($this->transactionDefinitions[$this->getEventContext()][$transactionDefinitionKey][$field] ?? null)
            : null;
        if ($readInTransaction !== null) {
            $collectionState = $this->loadDocumentCacheState($this->getCacheBaseKeys($id)[0]);
            $document = $this->decorateDocument(Event::DocumentRead, $collection, clone $readInTransaction);
            $listeners = $this->listens(Event::DocumentRead);
            if ($listeners !== []) {
                $this->dispatch(new Event\Document\Read($collection->getId(), $document), $listeners);
            }
            $this->attachCollectionCacheEpoch($document, $collectionState->value);

            return $document;
        }

        $collectionGranted = $this->authorization->isValid(new Input(PermissionType::Read, $collection->getPermissionsByType(PermissionType::Read)));
        $skipAuth = empty($joins)
            && $collection->getId() !== self::METADATA
            && $collectionGranted;

        $getDocument = fn () => $this->adapter->getDocument(
            $this->withJoinIndexed($this->withJoinAttributes($this->withJoinAuthorization($collection, $joinDocumentSecurity, $collectionGranted || $collection->getId() === self::METADATA), $joins, $joinedCollections), $joins, $joinedCollections),
            $id,
            $queries,
            $forUpdate
        );

        $document = $skipAuth ? $this->authorization->skip($getDocument) : $getDocument();
        if ($forUpdate && $queries === [] && empty($joins) && $this->preimageHooks !== [] && ! $document->isEmpty()) {
            $this->capturePreimage($collection, $document->getId(), $document);
        }
        $fillEpoch = $this->isReadFromReplica() ? null : $fillEpoch;
        $fillDefinition = $fillDefinition && ! $this->isReadFromReplica();

        if ($document->isEmpty()) {
            // The marker is shared by every reader, so a miss observed with authorization
            // enabled only proves absence once an unfiltered read agrees: an adapter may have
            // filtered the row out by the caller's permissions. Collection definitions are
            // never filtered that way, as every write resolves its collection through them.
            $missing = true;
            if ($fillEpoch !== null && empty($relationships) && ! $skipAuth && $collection->getId() !== self::METADATA) {
                $missing = $this->authorization->skip($getDocument)->isEmpty();
                $fillEpoch = $this->isReadFromReplica() ? null : $fillEpoch;
            }

            try {
                if ($fillEpoch !== null && empty($relationships) && $missing) {
                    $this->saveCachedDocument($documentKey, $field, $fillEpoch, [self::CACHE_EMPTY_MARKER => true], [], $version);
                } elseif ($fillDefinition) {
                    $this->saveCachedDefinition($documentKey, $field, [self::CACHE_EMPTY_MARKER => true], [], $version);
                }
            } catch (Exception $e) {
                Console::warning('Failed to save empty document to cache: '.$e->getMessage());
            }

            return $this->newDocument($collection->getId(), []);
        }

        if ($this->isTtlExpired($collection, $document)) {
            return $this->newDocument($collection->getId(), []);
        }

        $describedKey = '';
        $collectionState = new Epoch();
        if ($cacheable && $definition) {
            $describedKey = $this->getCacheBaseKeys($id)[0];
            $collectionState = $this->loadDocumentCacheState($describedKey);
            // A failed epoch read shows no writer. Saved, it would stop every reader from caching the collection's documents.
            $fillDefinition = $fillDefinition && ($collectionState->value !== null || $collectionState->blockedAt !== null);
        }

        $document = $this->castAfterDocument($collection, $document);
        self::placeSequenceBeforeId($document);

        // Convert to custom document type if mapped
        if (isset($this->documentTypes[$collection->getId()])) {
            $document = $this->convertDocument($collection->getId(), $document);
        }

        $document->setAttribute(Document::COLLECTION, $collection->getId());

        if ($collection->getId() !== self::METADATA) {
            if (! $this->authorization->isValid(new Input(PermissionType::Read, [
                ...$collection->getPermissionsByType(PermissionType::Read),
                ...($documentSecurity ? $document->getPermissionsByType(PermissionType::Read) : []),
            ]))) {
                return $this->newDocument($collection->getId(), []);
            }
        }

        $document = $this->casting($collection, $document);
        $document = $this->decode($collection, $document, $selections);
        if (! empty($joins)) {
            $document = $this->decodeJoins($document, $joinedByAlias);
            foreach ($outerJoinIds as $outerJoinId) {
                $document->removeAttribute($outerJoinId);
            }
        }

        // Skip relationship population if we're in batch mode (relationships will be populated later)
        if ($this->relationshipHook !== null && ! $this->relationshipHook->isInBatchPopulation() && $this->relationshipHook->isEnabled() && ! empty($relationships) && (empty($selects) || ! empty($nestedSelections))) {
            $documents = $this->silent(fn () => $this->relationshipHook->populateDocuments([$document], $collection, $this->relationshipHook->getFetchDepth(), $nestedSelections));
            $document = $documents[0];
        }

        try {
            if ($fillEpoch !== null && empty($relationships)) {
                $form = $this->cacheForms()->take($collection, $document);
                if ($form !== null) {
                    if ($mayEmbed && $form['embeds']) {
                        self::rememberEmbedding($collection->getId());
                        $field = $encryptedField;
                    }
                    $this->saveCachedDocument($documentKey, $field, $fillEpoch, $form['document'], $form['stored'], $version);
                }
            } elseif ($fillDefinition) {
                $this->saveCachedDefinition(
                    $documentKey,
                    $field,
                    $document->getArrayCopy(),
                    [
                        self::DOCUMENT_CACHE_COLLECTION_EPOCH => $collectionState->value,
                        self::DOCUMENT_CACHE_BLOCKED_AT => $collectionState->blockedAt,
                        self::DOCUMENT_CACHE_CHECKED_AT => \time(),
                    ],
                    $version,
                );
            }
        } catch (Exception $e) {
            if ($definition) {
                $this->definitionFillsFail = true;
            }
            Console::warning('Failed to save document to cache: '.$e->getMessage());
        }

        if ($transactionDefinition) {
            $this->transactionDefinitions[$this->getEventContext()][$transactionDefinitionKey][$field] = clone $document;
            if (! $cacheFailed) {
                $this->queueDefinitionRefill($transactionDefinitionKey, $field, $id);
            }
        }

        $document = $this->decorateDocument(Event::DocumentRead, $collection, $document);

        $listeners = $this->listens(Event::DocumentRead);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Read($collection->getId(), $document), $listeners);
        }

        $this->attachCollectionCacheEpoch($document, $collectionState->value);

        return $document;
    }

    /**
     * Whether a read inside a transaction may serve the document's cached copy: only when this
     * context's invalidation scope started the transaction and has not written the document. Ids
     * compare case-insensitively, as an adapter may match any casing of a written id.
     */
    private function isCachedInTransaction(string $documentKey): bool
    {
        $written = $this->transactionWrites[$this->getEventContext()] ?? null;

        return $written !== null && ! isset($written[\strtolower($documentKey)]);
    }

    /**
     * A replica may lag the primary, so what it served must not be cached for other readers.
     */
    private function isReadFromReplica(): bool
    {
        return $this->adapter instanceof ReadWritePool && $this->adapter->servedByReplica();
    }

    /**
     * What a read under $epoch may serve from a document's cache slot: its copy or the absence marker, with
     * the values the copy holds as stored, or null when the slot holds nothing for this read.
     *
     * @return array{array<mixed>, array<mixed>}|null
     */
    private function loadCachedDocument(string $documentKey, string $field, string $epoch): ?array
    {
        $entry = $this->cache->load($documentKey, self::TTL, $field);
        if (! \is_array($entry)) {
            return null;
        }

        $document = $entry[self::DOCUMENT_CACHE_VALUE] ?? null;
        if (
            ! \is_array($document)
            || ($entry[self::DOCUMENT_CACHE_EPOCH] ?? null) !== $epoch
            || ($entry[self::DOCUMENT_CACHE_FIELD] ?? null) !== $field
        ) {
            return null;
        }

        $stored = $entry[self::DOCUMENT_CACHE_STORED] ?? [];

        return \is_array($stored) ? [$document, $stored] : null;
    }

    /**
     * @param  array<mixed>  $document
     * @param  array<mixed>  $stored
     */
    private function saveCachedDocument(string $documentKey, string $field, string $epoch, array $document, array $stored, string $version): void
    {
        $entry = [
            self::DOCUMENT_CACHE_EPOCH => $epoch,
            self::DOCUMENT_CACHE_FIELD => $field,
            self::DOCUMENT_CACHE_VALUE => $document,
        ];
        if ($stored !== []) {
            $entry[self::DOCUMENT_CACHE_STORED] = $stored;
        }

        $this->cache->saveWithLease($documentKey, $entry, $field, $version);
    }

    /**
     * What the cache fields of a collection's documents start with: they are told apart when a document may have an
     * encrypted value, which the cache holds as stored, so a process that does not decode them never reads them. That
     * is a collection with an attribute using the `encrypt` filter, one with a filter of the application, which may
     * embed documents that have such values, and one related to either.
     *
     * The document cache holds a document of the last two kinds that embeds no such value without the prefix.
     */
    public function getCacheFieldPrefix(Document $collection): string
    {
        $seen = [$collection->getId() => true];

        return $this->mayHaveEncrypted(Collection::fromDocument($collection), $seen)
            ? self::DOCUMENT_CACHE_STORED_PREFIX
            : '';
    }

    /**
     * @param  array<string, true>  $seen  Ids of the collections looked at
     */
    private function mayHaveEncrypted(Collection $collection, array &$seen): bool
    {
        $profile = Stored::profile($collection);
        if ($profile['encrypted'] !== [] || $profile['open']) {
            return true;
        }

        foreach ($collection->attributes() as $attribute) {
            $related = $attribute->relationship?->relatedCollection;
            if ($related === null || isset($seen[$related])) {
                continue;
            }
            $seen[$related] = true;
            $definition = $this->silent(fn () => $this->findCollection($related));
            if ($definition !== null && $this->mayHaveEncrypted($definition, $seen)) {
                return true;
            }
        }

        return false;
    }

    /**
     * A document read from a collection as a cache may hold it, under a field starting with
     * {@see getCacheFieldPrefix()}: its array copy with the values of `encrypt` filters as stored, in the documents it
     * embeds too, and where they are. Null when it cannot be cached: such a value is not the one that was decoded, it
     * was read through a join, or an embedded document's collection is not found.
     *
     * @return array{document: array<string, mixed>, stored: list<array{path: list<int|string>, attributes: array<string, array{filters: list<string>, array: bool}>}>}|null
     */
    public function toCacheForm(Document $collection, Document $document): ?array
    {
        $form = $this->cacheForms()->take(Collection::fromDocument($collection), $document);
        if ($form === null || ($form['stored'] !== [] && $this->getCacheFieldPrefix($collection) === '')) {
            return null;
        }

        return ['document' => $form['document'], 'stored' => $form['stored']];
    }

    /**
     * The document of {@see toCacheForm()}, its values decoded. Check that it may be read first.
     *
     * @param  array<string, mixed>  $document
     * @param  array<mixed>  $stored
     *
     * @throws DatabaseException
     */
    public function fromCacheForm(string $collection, array $document, array $stored): Document
    {
        $document = $this->newDocument($collection, $document);
        $this->decodeCacheForms($document, $stored);

        return $document;
    }

    private function cacheForms(): Stored
    {
        return new Stored(fn (string $id): ?Collection => $this->silent(fn () => $this->findCollection($id)));
    }

    /**
     * Whether a copy cached without the prefix embeds encrypted values, decoded: another version may have saved it.
     *
     * @param  array<mixed>  $document
     */
    private function isEncryptedInCache(Collection $collection, array $document): bool
    {
        $document[Document::COLLECTION] = $collection->getId();

        return $this->cacheForms()->isEncrypted($document);
    }

    private static function rememberEmbedding(string $collection): void
    {
        if (\count(self::$embedding) >= self::EMBEDDING_LIMIT) {
            self::$embedding = [];
        }
        self::$embedding[$collection] = true;
    }

    /**
     * The document as the type mapped to its collection, with what is known of how its values were read.
     */
    private function convertDocument(string $collection, Document $document): Document
    {
        $converted = $this->newDocument($collection, $document->getArrayCopy())->setUndecoded($document->getUndecoded());
        Stored::carry($document, $converted);

        return $converted;
    }

    /**
     * Decode the values a cached copy holds as stored, in place.
     *
     * @param  array<mixed>  $stored  Where they are, as {@see toCacheForm()} lists them
     *
     * @throws DatabaseException
     */
    private function decodeCacheForms(Document $document, array $stored): void
    {
        /** @var array<array{path: list<int|string>, attributes: array<string, array{filters: list<string>, array: bool}>}> $stored */
        foreach ($stored as ['path' => $path, 'attributes' => $attributes]) {
            $node = $document;
            foreach ($path as $segment) {
                $node = match (true) {
                    $node instanceof Document => $node->getAttribute((string) $segment),
                    \is_array($node) => $node[$segment] ?? null,
                    default => null,
                };
            }
            if (! $node instanceof Document) {
                throw new DatabaseException('Cached document of collection "'.$document->getCollection().'" has no document at "'.\implode('.', $path).'"');
            }

            $undecoded = [];
            $forms = [];
            foreach ($attributes as $key => ['filters' => $filters, 'array' => $array]) {
                $value = $node->getAttribute($key);
                [$nodes, $failed] = $this->decodeNodes($filters, $array && \is_array($value) ? $value : [$value], $node, $key, $node->getCollection());
                $decoded = $array ? $nodes : $nodes[0];
                if ($failed) {
                    $undecoded[$key] = $value;
                }
                $forms[$key] = Stored::form($value, $decoded, $filters, $array);
                $node->setAttribute($key, $decoded);
            }
            $node->setUndecoded($undecoded);
            Stored::remember($node, $forms);
        }
    }

    /**
     * The Collection model of a collection definition's cached copy, as a deep clone of the one built
     * the last time this copy was read: it is built again whenever the copy read differs in any value.
     * The kept model has its permissions parsed, so its clones start with the parse, which each one
     * checks against its own permissions before using it.
     * A custom document type for the metadata collection is built on every read, as its constructor
     * may do more than copy the data.
     *
     * @param  array<string, mixed>  $cached
     */
    private function createDefinitionInstance(string $documentKey, array $cached): Document
    {
        if (($this->documentTypes[self::METADATA] ?? null) !== Collection::class) {
            return $this->newDocument(self::METADATA, $cached);
        }

        $entry = self::$definitionModels[$documentKey] ?? null;
        if ($entry !== null && $entry['source'] === $cached) {
            return clone $entry['model'];
        }

        $model = $this->newDocument(self::METADATA, $cached);

        if (\count(self::$definitionModels) >= self::DEFINITION_MODELS_LIMIT) {
            self::$definitionModels = [];
        }
        $kept = clone $model;
        try {
            $kept->getPermissions();
        } catch (StructureException) {
            // Permissions that do not parse fail where a clone's are read, as they would unparsed.
        }
        if ($kept instanceof Collection) {
            try {
                $kept->attributes();
                $kept->indexes();
            } catch (SchemaException) {
                // Models that do not build fail where a clone's are read, as they would unbuilt.
            }
        }
        self::$definitionModels[$documentKey] = ['source' => $cached, 'model' => $kept];

        return $model;
    }

    /**
     * What a read may serve from a collection definition's cache slot: its entry, carrying the epoch
     * the collection's documents are cached under, or null when the slot holds nothing for this read
     * or holds a blocked collection due for another look.
     *
     * @return array{document: array<mixed>, collectionEpoch?: mixed}|null
     */
    private function loadCachedDefinition(string $documentKey, string $field): ?array
    {
        $entry = $this->cache->load($documentKey, self::TTL, $field);
        if (
            ! \is_array($entry)
            || ! \is_array($entry[self::DOCUMENT_CACHE_VALUE] ?? null)
            || ($entry[self::DOCUMENT_CACHE_FIELD] ?? null) !== $field
        ) {
            return null;
        }

        if (isset($entry[self::DOCUMENT_CACHE_VALUE][self::CACHE_EMPTY_MARKER])) {
            return [self::DOCUMENT_CACHE_VALUE => $entry[self::DOCUMENT_CACHE_VALUE]];
        }

        $collectionEpoch = $entry[self::DOCUMENT_CACHE_COLLECTION_EPOCH] ?? null;
        if ($collectionEpoch === null) {
            $now = \time();
            $blockedAt = $entry[self::DOCUMENT_CACHE_BLOCKED_AT] ?? null;
            $checkedAt = $entry[self::DOCUMENT_CACHE_CHECKED_AT] ?? null;
            if (
                ! \is_int($blockedAt)
                || ! \is_int($checkedAt)
                || $blockedAt + $this->cacheWriterTimeout <= $now
                || $checkedAt + self::DOCUMENT_CACHE_RECHECK <= $now
            ) {
                return null;
            }
        }

        return [
            self::DOCUMENT_CACHE_VALUE => $entry[self::DOCUMENT_CACHE_VALUE],
            self::DOCUMENT_CACHE_COLLECTION_EPOCH => $collectionEpoch,
        ];
    }

    /**
     * An opaque version rejects definitions filled after a concurrent invalidation.
     *
     * @param  array<mixed>  $document
     * @param  array<string, mixed>  $validity
     */
    private function saveCachedDefinition(string $documentKey, string $field, array $document, array $validity, string $version): void
    {
        $this->cache->saveWithLease($documentKey, [
            ...$validity,
            self::DOCUMENT_CACHE_FIELD => $field,
            self::DOCUMENT_CACHE_VALUE => $document,
        ], $field, $version);

        $this->definitionFillsFail = false;
    }

    private function attachCollectionCacheEpoch(Document $definition, ?string $epoch): void
    {
        self::$collectionCacheEpochs ??= new WeakMap();
        if ($epoch === null) {
            unset(self::$collectionCacheEpochs[$definition]);

            return;
        }

        self::$collectionCacheEpochs[$definition] = $epoch;
    }

    /**
     * The epoch a collection's documents may be cached under, as read with its definition; null when
     * they must not be.
     */
    private function getCollectionCacheEpoch(Document $definition): ?string
    {
        $epochs = self::$collectionCacheEpochs;

        return $epochs !== null && isset($epochs[$definition]) ? $epochs[$definition] : null;
    }

    private function isTtlExpired(Document $collection, Document $document): bool
    {
        if (! $this->adapter->supports(Capability::IndexTtl)) {
            return false;
        }
        foreach (Collection::fromDocument($collection)->indexes() as $index) {
            if ($index->type !== IndexType::Ttl) {
                continue;
            }
            $seconds = $index->ttl ?? 0;
            $attribute = $index->attributes[0] ?? null;
            if ($seconds <= 0 || $attribute === null || $attribute === '') {
                return false;
            }
            $value = $document->getAttribute($attribute);
            if (\is_string($value)) {
                try {
                    $start = new PhpDateTime($value);

                    return (new PhpDateTime()) > $start->modify("+{$seconds} seconds");
                } catch (Throwable) {
                    return false;
                }
            }
        }

        return false;
    }

    /**
     * Strip non-selected attributes from documents based on select queries.
     *
     * @internal
     *
     * @param  array<Document>  $documents
     * @param  array<Query>  $selectQueries
     */
    public function applySelectFiltersToDocuments(array $documents, array $selectQueries): void
    {
        if (empty($selectQueries) || empty($documents)) {
            return;
        }

        // Collect all attributes to keep from select queries
        $attributesToKeep = [];
        foreach ($selectQueries as $selectQuery) {
            foreach ($selectQuery->getValues() as $value) {
                /** @var string $strValue */
                $strValue = $value;
                $attributesToKeep[$strValue] = true;
            }
        }

        // Early return if wildcard selector present
        if (isset($attributesToKeep['*'])) {
            return;
        }

        // Always preserve internal attributes (use hashmap for O(1) lookup)
        $internalKeys = \array_map(static fn (Attribute $attribute): string => $attribute->key, $this->internalAttributes());
        foreach ($internalKeys as $key) {
            /** @var string $key */
            $attributesToKeep[$key] = true;
        }

        foreach ($documents as $doc) {
            $allKeys = \array_keys($doc->getArrayCopy());
            foreach ($allKeys as $attrKey) {
                // Keep if: explicitly selected OR is internal attribute ($ prefix)
                if (! isset($attributesToKeep[$attrKey]) && ! \str_starts_with($attrKey, '$')) {
                    $doc->removeAttribute($attrKey);
                }
            }
        }
    }

    /**
     * Check, without writing anything, that the caller may create $document in $collection: what createDocument()
     * checks for the document itself (create on the collection) and for every related document nested in it, as
     * deep as createDocument() relates them, when the relationship hook is attached and enabled. A new related
     * document needs create on its collection; linking a stored one, by ID or as a document, needs update on it
     * (on its collection, or on the document under document security); a stored document the caller cannot read is
     * refused. For staging a write that runs later, such as an operation of a transaction committed by another
     * request; createDocument() runs the same checks when it writes. Related documents are first prepared by the
     * registered {@see \Utopia\Database\Hook\Nested} hooks, as createDocument() prepares them.
     *
     * Writes staged before the later one change what it finds. With $resolve, every related document is judged as
     * the later write would find it: $resolve(collection, ID) is given the collection identifier and the document ID
     * and returns the document as the staged writes leave it, with its permissions and whether or not the caller can
     * read it, an empty document when they delete it, or null when they leave it as stored. A related document the
     * staged writes delete is new to the later write, so it needs create rather than update.
     *
     * @param  string  $collection  The collection identifier
     * @param  Document  $document  The document a later createDocument() would be given; it is not changed
     * @param  (callable(string, string): ?Document)|null  $resolve  The staged view of a related document; null judges every one as stored
     *
     * @throws AuthorizationException When createDocument() would refuse the caller
     * @throws NotFoundException When the collection does not exist
     * @throws RelationshipException When a relationship value is not a document, an ID or a list of them
     */
    public function authorizeCreate(string $collection, Document $document, ?callable $resolve = null): void
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));

        if ($definition->getId() !== self::METADATA && ! $this->authorization->isValid(new Input(PermissionType::Create, $definition->getPermissionsByType(PermissionType::Create)))) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        if ($this->relationshipHook?->isEnabled()) {
            $this->relationshipHook->authorize($definition, $this->prepareNestedCopy($definition, $document, $this->nestedPreparation($resolve)), resolve: $resolve);
        }
    }

    /**
     * Check, without writing anything, that the caller may update $old with $document: update on the document (on its
     * collection, or on $old under document security) and, for every related document $document carries, what
     * authorizeCreate() checks for it. A related document $old already links needs no link check, only update when
     * it is sent as a document with attributes to change. Unlike updateDocument(), which lets an update that changes
     * nothing through with read permission, this always needs update. $resolve gives the staged view of related
     * documents as for authorizeCreate(); $old is the document as the staged writes leave it. Related documents are
     * first prepared by the registered {@see \Utopia\Database\Hook\Nested} hooks, as updateDocument() prepares them.
     *
     * @param  string  $collection  The collection identifier
     * @param  Document  $old  The stored document the update changes, as the caller reads it
     * @param  Document  $document  The changes a later updateDocument() would be given; it is not changed
     * @param  (callable(string, string): ?Document)|null  $resolve  The staged view of a related document; null judges every one as stored
     *
     * @throws AuthorizationException When updateDocument() would refuse the caller
     * @throws NotFoundException When the collection does not exist
     * @throws RelationshipException When a relationship value is not a document, an ID or a list of them
     */
    public function authorizeUpdate(string $collection, Document $old, Document $document, ?callable $resolve = null): void
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));

        if ($definition->getId() !== self::METADATA && ! $this->authorization->isValid(new Input(PermissionType::Update, [
            ...$definition->getPermissionsByType(PermissionType::Update),
            ...($definition->getAttribute('documentSecurity', false) ? $old->getPermissionsByType(PermissionType::Update) : []),
        ]))) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        if ($this->relationshipHook?->isEnabled()) {
            $this->relationshipHook->authorize($definition, $this->prepareNestedCopy($definition, $document, $this->nestedPreparation($resolve)), $old, $resolve);
        }
    }

    /**
     * Check, without writing anything, only the grants of the related documents nested in $document: the part of
     * authorizeCreate() and authorizeUpdate() that refuses a related document adding a permission for a role the
     * caller does not hold. It checks neither create nor update on $collection, on $document or on any related
     * collection or document, so it can run before them, as for a staged upsert that is not known to create or update
     * yet. Related documents are first prepared by the registered {@see \Utopia\Database\Hook\Nested} hooks, and
     * $resolve gives their staged view, both as for authorizeCreate(). The grants judged are the same whether the
     * later write creates or updates the document that relates them.
     *
     * It does nothing, and reads nothing, unless grants are checked ({@see Database::setCheckGrants()}), authorization
     * is enabled, and the relationship hook is attached and enabled.
     *
     * @param  string  $collection  The collection identifier
     * @param  Document  $document  The document, or the changes, a later write would be given; it is not changed
     * @param  (callable(string, string): ?Document)|null  $resolve  The staged view of a related document; null judges every one as stored
     *
     * @throws AuthorizationException When a related document adds a permission for a role the caller does not hold
     * @throws NotFoundException When the collection does not exist
     * @throws RelationshipException When a related document given as an array is not a valid document
     * @throws StructureException When a related document's permissions are malformed
     */
    public function authorizeGrants(string $collection, Document $document, ?callable $resolve = null): void
    {
        if (! $this->checksGrants() || ! $this->relationshipHook?->isEnabled()) {
            return;
        }

        $definition = $this->silent(fn () => $this->getCollection($collection));

        $this->prepareNestedCopy($definition, $document, $this->nestedPreparation($resolve));
    }

    /**
     * @param  string  $collection  The collection identifier
     * @param  Document  $document  The document to create
     * @return Document The created document with generated ID and timestamps
     *
     * @throws AuthorizationException
     * @throws DatabaseException
     * @throws StructureException
     */
    public function createDocument(string $collection, Document $document): Document
    {
        $this->assertCreateTenancy($collection);

        $collection = $this->silent(fn () => $this->getCollection($collection));

        $document = $this->prepareDocument($collection, $document);
        $preparation = $this->nestedPreparation(lock: true);

        /** @var array<int, array{Document, array<string, mixed>}> $copies */
        $copies = [];
        try {
            $document = $this->withMutation(Event::DocumentCreate, $document, function () use ($collection, $document, $preparation, &$copies) {
                $hook = $this->relationshipHook;
                if ($hook?->isEnabled()) {
                    if ($copies !== [] && $copies !== null) {
                        $hook->restore($copies);
                    }
                    $document = $this->prepareNestedCopy($collection, $document, $preparation);
                    $document = $this->silent(function () use ($hook, $collection, $document, &$copies): Document {
                        return $hook->afterDocumentCreate($collection, $document, $copies);
                    });
                }

                $document = $this->adapter->createDocument($collection, $document);
                if ($this->preimageHooks !== []) {
                    $this->withDocumentTenant(
                        $document,
                        fn () => $this->capturePreimage($collection, $document->getId(), null, $document->getSequence()),
                    );
                }
                $this->withDocumentTenant(
                    $document,
                    fn () => $this->purgeCachedDocumentInternal($collection->getId(), $document->getId())
                );

                return $document;
            });
        } catch (Throwable $error) {
            if ($copies !== [] && $copies !== null) {
                $this->relationshipHook?->restore($copies);
            }

            throw $error;
        }

        $hook = $this->relationshipHook;
        if ($hook !== null && ! $hook->isInBatchPopulation() && $hook->isEnabled()) {
            $fetchDepth = $hook->getWriteStackCount();
            $documents = $this->silent(fn () => $this->skipQueryHooks(fn () => $hook->populateDocuments([$document], $collection, $fetchDepth)));
            $document = $documents[0];
        }

        $document = $this->castAfterDocument($collection, $document);
        $document = $this->casting($collection, $document);
        $document = $this->decode($collection, $document);

        if (isset($this->documentTypes[$collection->getId()])) {
            $document = $this->convertDocument($collection->getId(), $document);
        }

        $document = $this->decorateDocument(Event::DocumentCreate, $collection, $document);

        $listeners = $this->listens(Event::DocumentCreate);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Created($collection->getId(), $document), $listeners);
        }

        return $document;
    }

    /**
     * Apply to a document everything createDocument() does before it writes the document: the tenancy and
     * permission checks, the generated attributes, encoding and validation. The relationship hook prepares
     * the related documents of a write this way and writes them through createPrepared().
     *
     * @internal
     *
     * @throws AuthorizationException
     * @throws DatabaseException
     * @throws StructureException
     */
    public function prepareCreate(Document $collection, Document $document): Document
    {
        $this->assertCreateTenancy($collection->getId());

        return $this->prepareDocument($collection, $document);
    }

    /**
     * Write documents prepared by prepareCreate() one at a time in the order given, each the way
     * createDocument() writes it, under one invalidation scope.
     *
     * @internal
     *
     * @param  list<array{Document, Document}>  $documents  Each prepared document after its collection
     *
     * @throws DuplicateException
     * @throws DatabaseException
     */
    public function createPrepared(array $documents): void
    {
        $this->withInvalidationScope(function () use ($documents): void {
            $collections = [];
            foreach ($documents as [$collection, $document]) {
                $collections[$collection->getId()][] = $document;
            }

            foreach ($collections as $created) {
                $this->blockMutation(Event::DocumentCreate, $created);
            }

            foreach ($documents as [$collection, $document]) {
                $document = $this->adapter->createDocument($collection, $document);
                if ($this->preimageHooks !== []) {
                    $this->withDocumentTenant(
                        $document,
                        fn () => $this->capturePreimage($collection, $document->getId(), null, $document->getSequence()),
                    );
                }
                $this->withDocumentTenant(
                    $document,
                    fn () => $this->purgeCachedDocumentInternal($collection->getId(), $document->getId())
                );
            }
        });
    }

    private function checksGrants(): bool
    {
        return $this->grantChecking()->get() && $this->authorization->getStatus();
    }

    /**
     * Null when the write leaves its related documents as given.
     *
     * @param  (callable(string, string): ?Document)|null  $resolve
     */
    private function nestedPreparation(?callable $resolve = null, bool $lock = false): ?Preparation
    {
        $check = $this->checksGrants();
        if (($this->nestedHooks === [] && ! $check) || ! $this->relationshipHook?->isEnabled()) {
            return null;
        }

        return new Preparation($this->nestedHooks, $check, $lock, $resolve === null ? null : $resolve(...));
    }

    /**
     * @throws AuthorizationException
     * @throws RelationshipException
     * @throws StructureException
     */
    private function prepareNested(Document $collection, Document $document, Preparation $preparation): Document
    {
        $hook = $this->relationshipHook;
        if ($hook === null) {
            return $document;
        }

        return $this->silent(fn (): Document => $hook->prepareNested($collection, $document, $preparation));
    }

    /**
     * Prepares a copy, so a write that runs again, as a retried transaction does, starts from the document given.
     *
     * @throws AuthorizationException
     * @throws RelationshipException
     * @throws StructureException
     */
    private function prepareNestedCopy(Document $collection, Document $document, ?Preparation $preparation): Document
    {
        if ($preparation === null) {
            return $document;
        }

        return $this->prepareNested($collection, clone $document, $preparation);
    }

    private static function holdsRelatedDocument(Collection $collection, Document $document): bool
    {
        foreach (self::relationshipAttributes($collection) as $attribute) {
            $value = $document->getAttribute($attribute->key);
            $values = \is_array($value) && \array_is_list($value) ? $value : [$value];
            foreach ($values as $related) {
                if ($related instanceof Document || (\is_array($related) && ! \array_is_list($related))) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * @throws DatabaseException
     */
    private function assertCreateTenancy(string $collection): void
    {
        if (
            $collection !== self::METADATA
            && $this->adapter->hasSharedTables()
            && ! $this->adapter->isTenantPerDocument()
            && empty($this->adapter->getTenant())
        ) {
            throw new DatabaseException('Missing tenant. Tenant must be set when table sharing is enabled.');
        }

        if (
            ! $this->adapter->hasSharedTables()
            && $this->adapter->isTenantPerDocument()
        ) {
            throw new DatabaseException('Shared tables must be enabled if tenant per document is enabled.');
        }
    }

    /**
     * @throws AuthorizationException
     * @throws DatabaseException
     * @throws StructureException
     */
    private function prepareDocument(Document $collection, Document $document): Document
    {
        if ($collection->getId() !== self::METADATA) {
            $isValid = $this->authorization->isValid(new Input(PermissionType::Create, $collection->getPermissionsByType(PermissionType::Create)));
            if (! $isValid) {
                throw new AuthorizationException($this->authorization->getDescription());
            }
        }

        $time = DateTime::now();

        $createdAt = $document->getCreatedAt();
        $updatedAt = $document->getUpdatedAt();

        $id = $document->getId();
        $document
            ->setAttribute(Document::ID, empty($id) ? Id::unique() : $id)
            ->setAttribute(Document::COLLECTION, $collection->getId())
            ->setAttribute(Document::CREATED_AT, ($createdAt === null || ! $this->datePreservation()->get()) ? $time : $createdAt)
            ->setAttribute(Document::UPDATED_AT, ($updatedAt === null || ! $this->datePreservation()->get()) ? $time : $updatedAt);

        if (empty($document->getPermissions())) {
            $document->setAttribute(Document::PERMISSIONS, []);
        }

        if ($this->adapter->hasSharedTables()) {
            if ($this->adapter->isTenantPerDocument()) {
                if (
                    $collection->getId() !== static::METADATA
                    && $document->getTenant() === null
                ) {
                    throw new DatabaseException('Missing tenant. Tenant must be set when tenant per document is enabled.');
                }
            } else {
                $document->setAttribute(Document::TENANT, $this->adapter->getTenant());
            }
        }

        $document = $this->encode($collection, $document);

        if ($this->validation()->get()) {
            $validator = new Permissions();
            if (! $validator->isValid($document->getPermissions())) {
                throw new DatabaseException($validator->getDescription());
            }
        }

        if ($this->validation()->get()) {
            $structure = new Structure(
                collection: $collection,
                profile: $this->profile()
            );
            if (! $structure->isValid($document)) {
                throw new StructureException($structure->getDescription());
            }
        }

        return $this->castBefore($collection, $document);
    }

    /**
     * Create Documents in a batch
     *
     * @param  string  $collection  The collection identifier
     * @param  array<Document>  $documents  The documents to create
     * @param  int  $batchSize  Number of documents per batch insert, at most BATCH_SIZE
     * @param  (callable(Document $document, ?Document $previous): void)|null  $onNext  Given each created document once its
     *                                                                                  batch is written, and null; an exception
     *                                                                                  it throws aborts the call
     * @return int The number of documents created
     *
     * @throws AuthorizationException
     * @throws LimitException When $batchSize is above BATCH_SIZE
     * @throws StructureException
     * @throws Throwable
     * @throws Exception
     */
    public function createDocuments(
        string $collection,
        array $documents,
        int $batchSize = self::BATCH_SIZE,
        ?callable $onNext = null,
    ): int {
        $batchSize = self::batchSize($batchSize);

        if (
            $this->adapter->hasSharedTables()
            && ! $this->adapter->isTenantPerDocument()
            && empty($this->adapter->getTenant())
        ) {
            throw new DatabaseException('Missing tenant. Tenant must be set when table sharing is enabled.');
        }

        if (! $this->adapter->hasSharedTables() && $this->adapter->isTenantPerDocument()) {
            throw new DatabaseException('Shared tables must be enabled if tenant per document is enabled.');
        }

        if (empty($documents)) {
            return 0;
        }

        $collection = $this->silent(fn () => $this->getCollection($collection));
        if ($collection->getId() !== self::METADATA) {
            if (! $this->authorization->isValid(new Input(PermissionType::Create, $collection->getPermissionsByType(PermissionType::Create)))) {
                throw new AuthorizationException($this->authorization->getDescription());
            }
        }

        $time = DateTime::now();
        $modified = 0;
        $hasRelationships = self::relationshipAttributes($collection) !== [];

        $preparation = $hasRelationships ? $this->nestedPreparation() : null;
        if ($preparation !== null) {
            foreach ($documents as $index => $document) {
                $documents[$index] = $this->prepareNested($collection, $document, $preparation);
            }
        }

        // Hoisted: validator only depends on the collection + adapter properties,
        // both stable for this call. Allocating once and reusing across all
        // documents avoids per-document construction and (with the in-class
        // memo) per-document `array_merge` of the attribute list.
        $validator = $this->validation()->get()
            ? new Structure(
                collection: $collection,
                profile: $this->profile()
            )
            : null;

        foreach ($documents as $document) {
            $createdAt = $document->getCreatedAt();
            $updatedAt = $document->getUpdatedAt();

            $document
                ->setAttribute(Document::ID, empty($document->getId()) ? Id::unique() : $document->getId())
                ->setAttribute(Document::COLLECTION, $collection->getId())
                ->setAttribute(Document::CREATED_AT, ($createdAt === null || ! $this->datePreservation()->get()) ? $time : $createdAt)
                ->setAttribute(Document::UPDATED_AT, ($updatedAt === null || ! $this->datePreservation()->get()) ? $time : $updatedAt);

            if (empty($document->getPermissions())) {
                $document->setAttribute(Document::PERMISSIONS, []);
            }

            if ($this->adapter->hasSharedTables()) {
                if ($this->adapter->isTenantPerDocument()) {
                    if ($document->getTenant() === null) {
                        throw new DatabaseException('Missing tenant. Tenant must be set when tenant per document is enabled.');
                    }
                } else {
                    $document->setAttribute(Document::TENANT, $this->adapter->getTenant());
                }
            }

            $document = $this->encode($collection, $document);

            if ($validator !== null) {
                if (! $validator->isValid($document)) {
                    throw new StructureException($validator->getDescription());
                }
            }

            if ($this->relationshipHook?->isEnabled()) {
                $document = $this->silent(fn () => $this->relationshipHook->afterDocumentCreate($collection, $document));
            }

            $document = $this->castBefore($collection, $document);
        }

        foreach (\array_chunk($documents, $batchSize) as $chunk) {
            $insert = fn () => $this->withMutation(
                Event::DocumentsCreate,
                $chunk,
                function () use ($collection, $chunk): array {
                    $batch = $this->adapter->createDocuments($collection, $chunk);
                    if ($this->preimageHooks !== [] && ! $this->ignoringDuplicates()->get()) {
                        $copies = \array_map(static fn (Document $document): Document => clone $document, $batch);
                        foreach ($this->adapter->getSequences($collection, $copies) as $created) {
                            $this->withDocumentTenant(
                                $created,
                                fn () => $this->capturePreimage($collection, $created->getId(), null, $created->getSequence()),
                            );
                        }
                    }

                    foreach ($chunk as $document) {
                        $this->withDocumentTenant(
                            $document,
                            fn () => $this->advanceCollectionCacheEpoch($collection->getId(), $document->getId())
                        );
                    }

                    return $batch;
                }
            );
            $batch = $this->ignoringDuplicates()->get()
                ? $this->adapter->ignoreDuplicates($insert)
                : $insert();

            if ($onNext !== null || $hasRelationships) {
                $batch = $this->adapter->getSequences($collection, $batch);
            }

            $hook = $this->relationshipHook;
            if ($hook !== null && ! $hook->isInBatchPopulation() && $hook->isEnabled()) {
                $batch = $this->silent(fn () => $this->skipQueryHooks(fn () => $hook->populateDocuments($batch, $collection, $hook->getFetchDepth())));
            }

            /** @var array<Document> $batch */
            $batch = \array_map(
                fn (Document $document) => $this->decode($collection, $this->casting($collection, $document)),
                $this->castAfter($collection, $batch)
            );

            $batch = $this->decorateDocuments(Event::DocumentsCreate, $collection, $batch);

            foreach ($batch as $document) {
                if ($onNext !== null) {
                    $onNext($document, null);
                }

                $modified++;
            }
        }

        $listeners = $this->listens(Event::DocumentsCreate);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\BatchCreated($collection->getId(), $modified), $listeners);
        }

        return $modified;
    }

    /**
     * @param  string  $collection  The collection identifier
     * @param  string  $id  The document identifier
     * @param  Document  $document  The document with updated fields
     * @return Document The updated document
     *
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws DuplicateException
     * @throws StructureException
     */
    public function updateDocument(string $collection, string $id, Document $document): Document
    {
        if (! $id) {
            throw new DatabaseException('Must define $id attribute');
        }

        $collection = $this->silent(fn () => $this->getCollection($collection));
        $preparation = $this->nestedPreparation(lock: true);
        $newUpdatedAt = $document->getUpdatedAt();
        $hasOperators = false;
        $cacheTarget = $collection->getId() === self::METADATA
            ? new Document([Document::ID => $id, Document::COLLECTION => self::METADATA])
            : $collection->getId();
        $document = $this->withMutation(Event::DocumentUpdate, $cacheTarget, function () use ($collection, $id, $document, $preparation, $newUpdatedAt, &$hasOperators) {
            $old = $this->authorization->skip(fn () => $this->silent(
                fn () => $this->skipQueryHooks(fn () => $this->readDocument($collection, $id, forUpdate: true))
            ));
            if ($old->isEmpty()) {
                return new Document();
            }
            $document = $this->prepareNestedCopy($collection, $document, $preparation);
            $time = DateTime::nowAfter($old->getUpdatedAt() ?: null);

            $skipPermissionsUpdate = true;

            if ($document->offsetExists(Document::PERMISSIONS)) {
                $originalPermissions = $old->getPermissions();
                $currentPermissions = $document->getPermissions();

                sort($originalPermissions);
                sort($currentPermissions);

                $skipPermissionsUpdate = ($originalPermissions === $currentPermissions);
            }
            $createdAt = $document->getCreatedAt();

            $document = \array_replace($old->getArrayCopy(), $document->getArrayCopy());
            $document[Document::COLLECTION] = $old->getAttribute(Document::COLLECTION); // Make sure user doesn't switch collection ID
            $document[Document::SEQUENCE] = $old->getSequence(); // Sequence is immutable, and adapters key the UPDATE on it
            if ($document[Document::ID] !== $old->getId()) {
                $skipPermissionsUpdate = false;
            }
            $document[Document::CREATED_AT] = ($createdAt === null || ! $this->datePreservation()->get()) ? $old->getCreatedAt() : $createdAt;

            if ($this->adapter->hasSharedTables()) {
                $document[Document::TENANT] = $old->getTenant(); // Make sure user doesn't switch tenant
            }
            $document = new Document($document);

            // Ahead of change detection: a dropped attribute is never persisted, so
            // counting it as a change would bump $updatedAt and fire an update event
            // for a write that leaves the stored document identical.
            $document = $this->removeUnknownAttributes($collection, $document);

            self::keepStored($document, $old, $this->roundOperators($collection, $document));

            $shouldUpdate = false;

            if ($collection->getId() !== self::METADATA) {
                $documentSecurity = $collection->getAttribute('documentSecurity', false);

                /** @var array<string, Attribute> $relationships */
                $relationships = [];
                foreach ($collection->attributes() as $attribute) {
                    if ($attribute->relationship !== null) {
                        $relationships[$attribute->key] = $attribute;
                    }
                }

                foreach ($document as $key => $value) {
                    if (Operator::isOperator($value)) {
                        $shouldUpdate = true;
                        break;
                    }
                }

                $internalKeys = [Document::COLLECTION, Document::TENANT, Document::SEQUENCE];

                // Compare if the document has any changes
                foreach ($document as $key => $value) {
                    if (\in_array($key, $internalKeys, true)) {
                        continue;
                    }

                    $relationship = isset($relationships[$key]) ? $relationships[$key]->relationship : null;
                    if ($relationship !== null) {
                        $relationType = $relationship->type;
                        $side = $relationships[$key]->side;
                        $storesKey = $relationType === RelationshipType::OneToOne
                            || ($relationType === RelationshipType::ManyToOne && $side === RelationshipSide::Parent)
                            || ($relationType === RelationshipType::OneToMany && $side === RelationshipSide::Child);

                        if (! $storesKey && $this->relationshipHook !== null && $this->relationshipHook->getWriteStackCount() >= Database::RELATION_MAX_DEPTH - 1) {
                            continue;
                        }

                        switch ($relationType) {
                            case RelationshipType::OneToOne:
                                $oldValue = $old->getAttribute($key) instanceof Document
                                    ? $old->getAttribute($key)->getId()
                                    : $old->getAttribute($key);

                                if ((\is_null($value) !== \is_null($oldValue))
                                    || (\is_string($value) && $value !== $oldValue)
                                    || ($value instanceof Document && $value->getId() !== $oldValue)
                                ) {
                                    $shouldUpdate = true;
                                }
                                break;
                            case RelationshipType::OneToMany:
                            case RelationshipType::ManyToOne:
                            case RelationshipType::ManyToMany:
                                if (
                                    ($relationType === RelationshipType::ManyToOne && $side === RelationshipSide::Parent) ||
                                    ($relationType === RelationshipType::OneToMany && $side === RelationshipSide::Child)
                                ) {
                                    $oldValue = $old->getAttribute($key) instanceof Document
                                        ? $old->getAttribute($key)->getId()
                                        : $old->getAttribute($key);

                                    if ((\is_null($value) !== \is_null($oldValue))
                                        || (\is_string($value) && $value !== $oldValue)
                                        || ($value instanceof Document && $value->getId() !== $oldValue)
                                    ) {
                                        $shouldUpdate = true;
                                    }
                                    break;
                                }

                                if (Operator::isOperator($value)) {
                                    $shouldUpdate = true;
                                    break;
                                }

                                if (! \is_array($value) || ! \array_is_list($value)) {
                                    throw new RelationshipException('Invalid relationship value. Must be either an array of documents or document IDs, '.\gettype($value).' given.');
                                }

                                /** @var array<mixed> $oldRelValues */
                                $oldRelValues = $old->getAttribute($key);
                                if (\count($oldRelValues) !== \count($value)) {
                                    $shouldUpdate = true;
                                    break;
                                }

                                foreach ($value as $index => $relation) {
                                    $oldValue = $oldRelValues[$index] instanceof Document
                                        ? $oldRelValues[$index]->getId()
                                        : $oldRelValues[$index];

                                    if (
                                        (\is_string($relation) && $relation !== $oldValue) ||
                                        ($relation instanceof Document && $relation->getId() !== $oldValue)
                                    ) {
                                        $shouldUpdate = true;
                                        break;
                                    }
                                }
                                break;
                        }

                        if ($shouldUpdate) {
                            break;
                        }

                        continue;
                    }

                    $oldValue = $old->getAttribute($key);

                    // If values are not equal we need to update document.
                    if (! self::valuesEqual($value, $oldValue)) {
                        $shouldUpdate = true;
                        break;
                    }
                }

                $updatePermissions = [
                    ...$collection->getPermissionsByType(PermissionType::Update),
                    ...($documentSecurity ? $old->getPermissionsByType(PermissionType::Update) : []),
                ];

                $readPermissions = [
                    ...$collection->getPermissionsByType(PermissionType::Read),
                    ...($documentSecurity ? $old->getPermissionsByType(PermissionType::Read) : []),
                ];

                if ($shouldUpdate) {
                    if (! $this->authorization->isValid(new Input(PermissionType::Update, $updatePermissions))) {
                        throw new AuthorizationException($this->authorization->getDescription());
                    }
                } else {
                    if (! $this->authorization->isValid(new Input(PermissionType::Read, $readPermissions))) {
                        throw new AuthorizationException($this->authorization->getDescription());
                    }
                }
            }

            if ($shouldUpdate) {
                $document->setAttribute(Document::UPDATED_AT, ($newUpdatedAt === null || ! $this->datePreservation()->get()) ? $time : $newUpdatedAt);
            }

            // Check if document was updated after the request timestamp
            $oldUpdatedAt = new PhpDateTime($old->getUpdatedAt() ?? 'now');
            $requestTimestamp = $this->requestTimestamp()->get();
            if ($requestTimestamp !== null && $oldUpdatedAt > $requestTimestamp) {
                throw new ConflictException('Document was updated after the request timestamp');
            }

            $storedAttributes = [];
            if ($this->validation()->get() && $collection->getId() !== self::METADATA) {
                foreach ($document as $key => $value) {
                    if ($old->offsetExists($key) && self::valuesEqual($value, $old->getAttribute($key))) {
                        $storedAttributes[] = $key;
                    }
                }
            }

            $undecoded = self::undecoded($document, $old);
            $document = $this->encode($collection, $document)->setAttributes($undecoded);

            if ($this->validation()->get()) {
                $structureValidator = new Structure(
                    collection: $collection,
                    profile: $this->profile(),
                    currentDocument: $old,
                    storedAttributes: $storedAttributes,
                );
                if (! $structureValidator->isValid($document)) { // Make sure updated structure still apply collection rules (if any)
                    throw new StructureException($structureValidator->getDescription());
                }
            }

            if ($this->relationshipHook?->isEnabled()) {
                $document = $this->silent(fn () => $this->relationshipHook->afterDocumentUpdate($collection, $old, $document));
            }

            foreach ($document->getArrayCopy() as $value) {
                if (Operator::isOperator($value)) {
                    $hasOperators = true;
                    break;
                }
            }

            $document = $this->castBefore($collection, $document);

            $this->authorization->skip(fn () => $this->adapter->updateDocument($collection, $old->getId(), $document, $skipPermissionsUpdate));

            $document = $this->castAfterDocument($collection, $document);

            $purgedIds = \array_values(\array_unique([$id, $old->getId(), $document->getId()]));

            foreach ($purgedIds as $purgedId) {
                $this->purgeCachedDocumentInternal($collection->getId(), $purgedId);
            }

            foreach ($purgedIds as $purgedId) {
                $this->queueDocumentPurge($collection->getId(), $purgedId);
            }

            if ($hasOperators) {
                $refetched = $this->refetchDocuments($collection, [$document]);
                $document = $refetched[0];
            }

            return $document;
        });

        if ($document->isEmpty()) {
            return $document;
        }

        $hook = $this->relationshipHook;
        if ($hook !== null && ! $hook->isInBatchPopulation() && $hook->isEnabled()) {
            $documents = $this->silent(fn () => $this->skipQueryHooks(fn () => $hook->populateDocuments([$document], $collection, $hook->getFetchDepth())));
            $document = $documents[0];
        }

        if (! $hasOperators) {
            $document = $this->decode($collection, $document);
        }

        // Convert to custom document type if mapped
        if (isset($this->documentTypes[$collection->getId()])) {
            $document = $this->convertDocument($collection->getId(), $document);
        }

        $document = $this->decorateDocument(Event::DocumentUpdate, $collection, $document);

        $listeners = $this->listens(Event::DocumentUpdate);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Updated($collection->getId(), $document), $listeners);
        }

        return $document;
    }

    /**
     * Updates all documents which match the given queries.
     *
     * @param  string  $collection  The collection identifier
     * @param  Document  $updates  The document containing fields to update
     * @param  array<Query>  $queries  Queries to filter documents for update
     * @param  int  $batchSize  Number of documents per batch update, at most BATCH_SIZE
     * @param  (callable(Document $document, ?Document $previous): void)|null  $onNext  Given each updated document once its
     *                                                                                  batch is written, and a copy of the
     *                                                                                  stored document it updated; an exception
     *                                                                                  it throws aborts the call
     * @return int The number of documents updated
     *
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DuplicateException
     * @throws LimitException When $batchSize is above BATCH_SIZE
     * @throws QueryException
     * @throws StructureException
     * @throws TimeoutException
     * @throws Throwable
     * @throws Exception
     */
    public function updateDocuments(
        string $collection,
        Document $updates,
        array $queries = [],
        int $batchSize = self::BATCH_SIZE,
        ?callable $onNext = null,
    ): int {
        $batchSize = self::batchSize($batchSize);

        $this->rejectJoins($queries, 'Join queries are not supported for bulk updates');

        if ($updates->isEmpty()) {
            return 0;
        }

        $collection = $this->silent(fn () => $this->getCollection($collection));

        foreach ($this->roundOperators($collection, $updates) as $key) {
            $updates->removeAttribute($key);
        }
        if ($updates->isEmpty()) {
            return 0;
        }

        if ($this->checksGrants() && $this->relationshipHook?->isEnabled() && self::holdsRelatedDocument($collection, $updates)) {
            throw new RelationshipException('Invalid relationship value. A bulk update takes related documents by ID while grants are checked.');
        }

        $documentSecurity = $collection->getAttribute('documentSecurity', false);
        $skipAuth = $this->authorization->isValid(new Input(PermissionType::Update, $collection->getPermissionsByType(PermissionType::Update)));

        if (! $skipAuth && ! $documentSecurity && $collection->getId() !== self::METADATA) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        $this->checkQueryTypes($queries);
        $queries = $this->withoutRelationshipQueries($queries);

        if ($this->validation()->get()) {
            $validator = $this->getQueriesValidator($collection, $queries);

            if (! $validator->isValid($queries)) {
                throw new QueryException($validator->getDescription());
            }
        }

        $parsed = Query::groupByType($queries);
        $limit = $parsed->limit;
        $cursor = $parsed->cursor;

        if (! empty($cursor) && $cursor->getCollection() !== $collection->getId()) {
            throw new DatabaseException('Cursor document must be from the same Collection.');
        }

        unset($updates[Document::ID]);
        unset($updates[Document::TENANT]);

        if (($updates->getCreatedAt() === null || ! $this->datePreservation()->get())) {
            unset($updates[Document::CREATED_AT]);
        } else {
            $updates[Document::CREATED_AT] = $updates->getCreatedAt();
        }

        if ($this->adapter->hasSharedTables()) {
            $updates[Document::TENANT] = $this->adapter->getTenant();
        }

        $updatedAt = $updates->getUpdatedAt();
        $updates[Document::UPDATED_AT] = ($updatedAt === null || ! $this->datePreservation()->get()) ? DateTime::now() : $updatedAt;

        $decodedUpdates = clone $updates;
        $updates = $this->encode(
            $collection,
            $updates,
            applyDefaults: false
        );

        if ($this->validation()->get()) {
            $validator = new PartialStructure(
                collection: $collection,
                profile: $this->profile(),
            );

            if (! $validator->isValid($updates)) {
                throw new StructureException($validator->getDescription());
            }
        }

        $hasOperators = false;
        $adapterData = [];
        foreach ($updates->getArrayCopy() as $key => $value) {
            if ($value instanceof Operator) {
                $hasOperators = true;
                $value = clone $value;
            }
            $adapterData[$key] = $value;
        }
        $selections = $this->validateSelections($collection, $parsed->selections);
        $decodedKeys = $selections === []
            ? []
            : \array_values(\array_unique([...$selections, ...\array_map(\strval(...), \array_keys($adapterData))]));
        $adapterUpdates = $this->castBefore($collection, new Document($adapterData));

        $originalLimit = $limit;
        $last = $cursor;
        $modified = 0;

        while (true) {
            if ($limit && $limit < $batchSize) {
                $batchSize = $limit;
            } elseif (! empty($limit)) {
                $limit -= $batchSize;
            }

            $new = [
                Query::limit($batchSize),
            ];

            if (! empty($last)) {
                $new[] = Query::cursorAfter($last);
            }

            $batch = $this->silent(fn () => $this->skipQueryHooks(fn () => $this->fetch(
                $collection,
                array_merge($new, $queries),
                PermissionType::Update,
                false,
            )));

            if (empty($batch)) {
                break;
            }

            $old = array_map(fn ($doc) => clone $doc, $batch);
            $currentPermissions = $updates->getPermissions();
            sort($currentPermissions);

            $cacheTarget = $collection->getId() === self::METADATA ? $batch : $collection->getId();
            $found = $batch;
            $this->withMutation(Event::DocumentsUpdate, $cacheTarget, function () use ($collection, $updates, $decodedUpdates, $adapterUpdates, &$batch, $found, $currentPermissions) {
                $keepsPermissions = [];
                foreach ($found as $index => $document) {
                    $skipPermissionsUpdate = true;

                    if ($updates->offsetExists(Document::PERMISSIONS)) {
                        if (! $document->offsetExists(Document::PERMISSIONS)) {
                            throw new QueryException('Permission document missing in select');
                        }

                        $originalPermissions = $document->getPermissions();

                        \sort($originalPermissions);

                        $skipPermissionsUpdate = ($originalPermissions === $currentPermissions);
                    }

                    // An id repeats across tenants in a tenant-per-document batch: one that changes its permissions
                    // keeps the permission rows of every document under that id rewritten.
                    $keepsPermissions[$document->getId()] = $skipPermissionsUpdate && ($keepsPermissions[$document->getId()] ?? true);

                    $updateData = [];
                    foreach ($decodedUpdates->getArrayCopy() as $key => $value) {
                        $updateData[$key] = $value instanceof Operator ? clone $value : $value;
                    }
                    $new = new Document(\array_replace($document->getArrayCopy(), $updateData));

                    $hook = $this->relationshipHook;
                    if ($hook?->isEnabled()) {
                        $this->silent(fn () => $hook->afterDocumentUpdate($collection, $document, $new));
                    }

                    try {
                        $oldUpdatedAt = new PhpDateTime($document->getUpdatedAt() ?? 'now');
                    } catch (Exception $e) {
                        throw new DatabaseException($e->getMessage(), $e->getCode(), $e);
                    }

                    $requestTimestamp = $this->requestTimestamp()->get();
                    if ($requestTimestamp !== null && $oldUpdatedAt > $requestTimestamp) {
                        throw new ConflictException('Document was updated after the request timestamp');
                    }

                    $undecoded = self::undecoded($new, $document);
                    $document = $new;

                    $encoded = $this->encode($collection, $document)->setAttributes($undecoded);
                    $batch[$index] = $this->castBefore($collection, $encoded);
                }

                $this->captureBatchPreimages($collection, $found);

                $this->adapter->updateDocuments(
                    $collection,
                    $adapterUpdates,
                    $batch,
                    \array_filter($keepsPermissions),
                );

                foreach ($batch as $document) {
                    $this->withDocumentTenant(
                        $document,
                        fn () => $this->advanceCollectionCacheEpoch($collection->getId(), $document->getId())
                    );
                }

                $this->queueDocumentPurges($collection->getId(), $batch);
            });

            if ($hasOperators) {
                $batch = $this->refetchDocuments($collection, $batch, $parsed->selections);
            }

            // The operator refetch goes through find(), which already decoded every document;
            // decoding again would run each decode filter twice.
            /** @var array<Document> $batch */
            $batch = $this->castAfter($collection, $batch);
            if (! $hasOperators) {
                $batch = \array_map(
                    fn (Document $doc) => $this->decode($collection, $doc, $decodedKeys),
                    $batch
                );
            }

            $batch = $this->decorateDocuments(Event::DocumentsUpdate, $collection, $batch);

            foreach ($batch as $index => $doc) {
                if ($onNext !== null) {
                    $onNext($doc, $old[$index]);
                }
                $modified++;
            }

            if (count($batch) < $batchSize) {
                break;
            } elseif ($originalLimit && $modified == $originalLimit) {
                break;
            }

            /** @var Document|false $last */
            $last = \end($batch);
        }

        $listeners = $this->listens(Event::DocumentsUpdate);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\BatchUpdated($collection->getId(), $modified), $listeners);
        }

        return $modified;
    }

    /**
     * Create or update a single document.
     *
     * @param  string  $collection  The collection identifier
     * @param  Document  $document  The document to create or update; see upsertDocuments() for what it holds after
     * @return Document The created or updated document, or the stored one when nothing changed, which fires no event
     *
     * @throws StructureException
     * @throws Throwable
     */
    public function upsertDocument(
        string $collection,
        Document $document,
    ): Document {
        return $this->upsertSingle($collection, $document);
    }

    /**
     * upsertDocument(), telling $onStored the id the document is stored under, which the result does not hold when
     * nothing changed and the caller may not read it.
     *
     * @internal
     *
     * @param  (callable(string $id): void)|null  $onStored
     *
     * @throws Throwable
     */
    protected function upsertSingle(string $collection, Document $document, ?callable $onStored = null): Document
    {
        $result = null;
        $created = false;
        $id = $document->getId();

        $this->upsert(
            $collection,
            [$document],
            1,
            function (Document $upserted, ?Document $previous) use (&$result, &$created): void {
                $result = $upserted;
                $created = $previous === null;
            },
            null,
            function (Document $stored) use (&$id): void {
                $id = $stored->getId();
            },
        );

        if ($onStored !== null) {
            $onStored($result?->getId() ?? $id);
        }

        if ($result === null) {
            return $this->skipQueryHooks(fn (): Document => $this->getDocument($collection, $id));
        }

        $listeners = $this->listens(Event::DocumentUpsert);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Upserted($collection, $result, $created), $listeners);
        }

        return $result;
    }

    /**
     * Create or update documents. With $increase, an update adds the given document's value of that attribute to
     * the stored one instead of replacing it. Each batch is written in a transaction of its own. With no transaction
     * already open each batch commits on its own, so an error in a later batch leaves the earlier batches written;
     * inside an enclosing transaction the batches belong to it, and its rollback discards them. A given document
     * without an id is given one at once. Once its batch has committed, or the enclosing transaction has, each given
     * document holds what was written, or the stored document when it changed nothing; an attribute increased by
     * $increase holds the amount it was increased by, and one given an operator still holds an operator, not the
     * value it resolved to. A commit that cannot be confirmed, or a transaction begun on the adapter, whose commit
     * the database does not see, leaves the given documents as given.
     *
     * @param  string  $collection  The collection identifier
     * @param  array<Document>  $documents  The documents to create or update
     * @param  int  $batchSize  Number of documents per batch, at most BATCH_SIZE
     * @param  (callable(Document $document, ?Document $previous): void)|null  $onNext  Given each upserted document once its
     *                                                                                  batch is written, and the stored document
     *                                                                                  it updated, or null when it was created;
     *                                                                                  an exception it throws aborts the call
     * @param  string|null  $increase  The attribute an update increases by the document's value
     * @return int The number of documents created or updated
     *
     * @throws DuplicateException When two documents resolve to the same stored document, in any batch
     * @throws LimitException When $batchSize is above BATCH_SIZE
     * @throws StructureException
     * @throws Throwable
     * @throws Exception
     */
    public function upsertDocuments(
        string $collection,
        array $documents,
        int $batchSize = self::BATCH_SIZE,
        ?callable $onNext = null,
        ?string $increase = null,
    ): int {
        return $this->upsertInBatches($collection, $documents, $batchSize, $onNext, $increase);
    }

    /**
     * upsertDocuments(), telling $onBatch, as each batch is written, how many of the given documents the batches
     * written so far hold, in the order given, whether they changed them or not, and what the batch wrote of each of
     * its documents, or the stored document it left unchanged, by the key of the given document: what the given
     * documents hold once the write commits.
     *
     * @internal
     *
     * @param  array<Document>  $documents
     * @param  (callable(Document $document, ?Document $previous): void)|null  $onNext
     * @param  (callable(int $written, array<int|string, Document> $documents): void)|null  $onBatch
     *
     * @throws Throwable
     */
    protected function upsertInBatches(
        string $collection,
        array $documents,
        int $batchSize = self::BATCH_SIZE,
        ?callable $onNext = null,
        ?string $increase = null,
        ?callable $onBatch = null,
    ): int {
        [$created, $updated] = $this->upsert($collection, $documents, self::batchSize($batchSize), $onNext, $increase, onBatch: $onBatch);

        $listeners = $documents === [] ? [] : $this->listens(Event::DocumentsUpsert);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\BatchUpserted($collection, $created, $updated), $listeners);
        }

        return $created + $updated;
    }

    /**
     * @param  array<Document>  $documents
     * @param  int<1, max>  $batchSize
     * @param  (callable(Document $document, ?Document $previous): void)|null  $onNext
     * @param  (callable(Document $stored): void)|null  $onSkip  Given each stored document a given document leaves unchanged
     * @param  (callable(int $written, array<int|string, Document> $documents): void)|null  $onBatch  Given how many of
     *                                                                                              the documents the
     *                                                                                              batches written so
     *                                                                                              far hold, and the
     *                                                                                              batch's documents
     *                                                                                              as written
     * @return array{int, int} How many documents were created and how many updated
     *
     * @throws StructureException
     * @throws Throwable
     * @throws Exception
     */
    private function upsert(
        string $collection,
        array $documents,
        int $batchSize,
        ?callable $onNext,
        ?string $increase,
        ?callable $onSkip = null,
        ?callable $onBatch = null,
    ): array {
        if (! $this->adapterHasFeature(Feature\Upserts::class)) {
            throw new DatabaseException('Adapter does not support upserts');
        }
        $adapter = $this->adapter;

        if (
            $adapter->hasSharedTables()
            && ! $adapter->isTenantPerDocument()
            && empty($adapter->getTenant())
        ) {
            throw new DatabaseException('Missing tenant. Tenant must be set when table sharing is enabled.');
        }

        if (! $adapter->hasSharedTables() && $adapter->isTenantPerDocument()) {
            throw new DatabaseException('Shared tables must be enabled if tenant per document is enabled.');
        }

        if (empty($documents)) {
            return [0, 0];
        }

        $collection = $this->silent(fn () => $this->getCollection($collection));
        $time = DateTime::now();
        $created = 0;
        $updated = 0;
        foreach ($documents as $document) {
            if ($document->getId() === '') {
                $document->setAttribute(Document::ID, Id::unique());
            }
        }
        $given = $documents;
        $hasRelationships = self::relationshipAttributes($collection) !== [];
        $preparation = $hasRelationships ? $this->nestedPreparation() : null;
        if ($preparation !== null) {
            foreach ($documents as $key => $document) {
                $documents[$key] = $this->prepareNestedCopy($collection, $document, $preparation);
            }
        }
        $internalKeys = \array_flip(\array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            self::internalAttributesFor(true)
        ));
        $declaredKeys = \array_flip(\array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            $collection->attributes()
        ));
        $identities = \array_map($this->getDocumentIdentity(...), $documents);

        // Required because *some* DBs will allow duplicate IDs for upsert
        if (\count($identities) !== \count(\array_unique($identities))) {
            throw new DuplicateException('Duplicate document IDs found in the input array.');
        }

        $batches = \array_chunk($documents, $batchSize, true);
        if (\count($batches) > 1) {
            $this->checkUpsert($collection, $batches, $internalKeys, $declaredKeys, $time, $increase);
        }

        $resolved = [];
        $written = 0;
        foreach ($batches as $input) {
            $written += \count($input);
            [$chunk, $hasOperators, $batch, $seen, $skipped, $working] = $this->upsertBatch($adapter, $collection, $input, $given, $internalKeys, $declaredKeys, $time, $increase, $resolved, $written, $onBatch);
            $resolved += \array_flip($seen);

            if ($onBatch !== null) {
                $onBatch($written, $working);
            }

            if ($onSkip !== null) {
                foreach ($skipped as $stored) {
                    $onSkip($stored);
                }
            }

            if ($chunk === []) {
                $this->returnWritten($given, $working);

                continue;
            }

            $changes = \array_values($chunk);

            foreach ($batch as $index => $document) {
                if (empty($document->getSequence()) && ! empty($changes[$index]->old->getSequence())) {
                    $document->setAttribute(Document::SEQUENCE, $changes[$index]->old->getSequence());
                }
            }

            if ($onNext !== null || $hasRelationships) {
                $batch = $adapter->getSequences($collection, $batch);
            }

            foreach ($changes as $change) {
                if ($change->old->isEmpty()) {
                    $created++;
                } else {
                    $updated++;
                }
            }

            $hook = $this->relationshipHook;
            if ($hook !== null && ! $hook->isInBatchPopulation() && $hook->isEnabled()) {
                $batch = $this->silent(fn () => $this->skipQueryHooks(fn () => $hook->populateDocuments($batch, $collection, $hook->getFetchDepth())));
            }

            if ($hasOperators && $onNext !== null) {
                $batch = $this->refetchDocuments($collection, $batch);
            }

            /** @var array<Document> $batch */
            $batch = $this->castAfter($collection, $batch);
            if (! $hasOperators) {
                $batch = \array_map(
                    fn (Document $document) => $this->decode($collection, $document),
                    $batch
                );
            }

            $batch = $this->decorateDocuments(Event::DocumentsUpsert, $collection, $batch);
            $this->returnWritten($given, $working);

            foreach ($batch as $index => $document) {
                $old = $changes[$index]->old;

                if (! $old->isEmpty()) {
                    $old = $this->castAfterDocument($collection, $old);
                }

                if ($onNext !== null) {
                    $onNext($document, $old->isEmpty() ? null : $old);
                }
            }
        }

        return [$created, $updated];
    }

    /**
     * Check every document of an upsert of several batches against the stored documents, without locks, before the
     * first batch is written: each batch commits on its own, so a document refused in a later one would leave the
     * earlier ones written. Each batch checks its documents again as locked. A later batch can still fail, and the
     * earlier ones then stay written, on a concurrent write, an invalid relationship value, a unique value that another
     * stored document holds, or two new ids in different batches that differ only in case.
     *
     * @param  list<array<int|string, Document>>  $batches
     * @param  array<string, int>  $internalKeys
     * @param  array<string, int>  $declaredKeys
     *
     * @throws Throwable
     */
    private function checkUpsert(
        Collection $collection,
        array $batches,
        array $internalKeys,
        array $declaredKeys,
        string $time,
        ?string $increase,
    ): void {
        $identities = [];
        foreach ($batches as $input) {
            $stored = $this->findDocumentsToUpsert($collection, $input, lock: false);
            foreach ($input as $document) {
                $old = $stored[$this->upsertKey($document)] ?? new Document();
                $identities[] = $this->getDocumentIdentity($old->isEmpty() ? $document : $old);
                $this->mergeUpsert($collection, self::workingCopy($document), $old, $old, $internalKeys, $declaredKeys, $time, $increase);
            }
        }

        if (\count($identities) !== \count(\array_unique($identities))) {
            throw new DuplicateException('Duplicate document IDs found in the input array.');
        }
    }

    /**
     * Write one batch of an upsert in a transaction of its own, merging each document onto its stored document as
     * locked there. A document with no stored document is created, and a concurrent write that created it first
     * fails the batch: when the failed write ran in a transaction, which rolls the whole batch back, the batch then
     * runs again, at most CREATE_RETRIES times. It then finds the document stored, or, when it was deleted meanwhile and
     * no transaction encloses the upsert, creates it. Without a transaction, as on a standalone MongoDB
     * server, the writes before it stay applied, so running them again could apply an increase twice: the failure
     * is thrown instead. Returns the changes written and whether any has an operator, the written documents, the
     * identities the batch resolved, the stored documents left unchanged, and each document as prepared, or the
     * stored document it left unchanged, the changes and the documents by the key of the given document.
     *
     * @param  Adapter&Feature\Upserts  $adapter  The adapter, which has the feature itself or through the adapters it delegates to
     * @param  array<int|string, Document>  $input
     * @param  array<int|string, Document>  $given  The documents the caller passed, by the keys of $input
     * @param  array<string, int>  $internalKeys
     * @param  array<string, int>  $declaredKeys
     * @param  array<int|string, int>  $resolved  The identities of the stored documents the earlier batches resolved
     * @param  int  $count  How many documents the batches hold up to and including this one
     * @param  (callable(int $written, array<int|string, Document> $documents): void)|null  $onBatch  Told of the batch
     *                                                                                              here only when the
     *                                                                                              call fails though
     *                                                                                              the batch committed
     * @return array{array<int|string, Change>, bool, array<Document>, list<string>, list<Document>, array<int|string, Document>}
     *
     * @throws Throwable
     */
    private function upsertBatch(
        Adapter $adapter,
        Collection $collection,
        array $input,
        array $given,
        array $internalKeys,
        array $declaredKeys,
        string $time,
        ?string $increase,
        array $resolved,
        int $count,
        ?callable $onBatch,
    ): array {
        $failure = null;
        /** @var array{written: array<int|string, Document>, changed: array<int|string, Change>}|null $committed */
        $committed = null;
        $enclosed = $adapter->inTransaction();

        for ($attempt = 0; ; $attempt++) {
            // Populated from the locked rows instead
            $find = fn (): array => $this->skipRelationships(fn (): array => $this->findDocumentsToUpsert($collection, $input, lock: $failure !== null));
            $stored = $failure === null || $enclosed ? $find() : $this->repeatOnDeadlock($find);
            if ($failure !== null && \array_intersect_key($stored, $failure->created) === [] && ($enclosed || ! self::mayCreateAgain($failure))) {
                throw $failure->duplicate;
            }

            $write = function () use ($adapter, $collection, $input, &$committed, $stored, $internalKeys, $declaredKeys, $time, $increase, $resolved): array {
                $existing = $this->lockDocumentsToUpsert($collection, $stored);
                $chunk = [];
                $working = [];
                $identities = [];
                $skipped = [];
                $creating = [];
                $hasOperators = false;

                foreach ($input as $key => $document) {
                    [$old, $row] = $existing[$this->upsertKey($document)] ?? [new Document(), new Document()];
                    if (! $old->isEmpty()) {
                        $identities[] = $this->getDocumentIdentity($old);
                    }

                    $working[$key] = self::workingCopy($document);
                    $change = $this->prepareUpsert($collection, $working[$key], $old, $row, $internalKeys, $declaredKeys, $time, $increase);
                    if ($change === null) {
                        if (! $old->isEmpty()) {
                            $skipped[] = $old;
                            $working[$key] = $old;
                        }

                        continue;
                    }

                    if ($old->isEmpty()) {
                        $identities[] = $this->getDocumentIdentity($change->new);
                        $creating[$this->upsertKey($document)] = true;
                    }
                    $hasOperators = $hasOperators || Operator::extractOperators($change->new->getArrayCopy())['operators'] !== [];
                    $chunk[$key] = $change;
                }

                if (\count($identities) !== \count(\array_unique($identities)) || \array_intersect_key(\array_flip($identities), $resolved) !== []) {
                    throw new DuplicateException('Duplicate document IDs found in the input array.');
                }

                if ($chunk === []) {
                    return [[], false, [], $identities, $skipped, $working];
                }

                $changes = \array_values($chunk);
                $this->blockMutation(Event::DocumentsUpsert, \array_map(static fn (Change $change): Document => $change->new, $changes));

                try {
                    $batch = $this->authorization->skip(fn () => $adapter->upsertDocuments(
                        $collection,
                        $changes,
                        $increase,
                    ));
                } catch (DuplicateException $error) {
                    if ($creating !== [] && $adapter->inTransaction()) {
                        throw new CollisionException($error, $creating);
                    }

                    throw $error;
                }

                foreach ($batch as $document) {
                    $this->withDocumentTenant(
                        $document,
                        fn () => $this->advanceCollectionCacheEpoch($collection->getId(), $document->getId())
                    );
                }

                $this->queueDocumentPurges($collection->getId(), $batch);
                $this->onceCommitted(static function () use (&$committed, $working, $chunk): void {
                    $committed = ['written' => $working, 'changed' => $chunk];
                });

                return [$chunk, $hasOperators, $batch, $identities, $skipped, $working];
            };

            try {
                /** @var array{array<int|string, Change>, bool, array<Document>, list<string>, list<Document>, array<int|string, Document>} $written */
                $written = $this->withInvalidationScope(fn () => $this->withAdapterTransaction($write));

                return $written;
            } catch (CollisionException $collision) {
                if ($attempt >= self::CREATE_RETRIES) {
                    throw $collision->duplicate;
                }

                $failure = $collision;
            } catch (Throwable $error) {
                // A purge listener that throws after the commit ends the call, though the batch is written
                if (! $enclosed && $committed !== null) {
                    $written = $committed['written'];
                    foreach (\array_keys($committed['changed']) as $key) {
                        $written[$key] = $this->decode($collection, $this->castAfterDocument($collection, clone $written[$key]));
                    }
                    if ($onBatch !== null) {
                        $onBatch($count, $written);
                    }
                    $this->returnWritten($given, $written);
                }

                throw $error;
            }
        }
    }

    /**
     * Whether a create of which no document is found stored any more collided with one deleted since, so that it can run
     * again: only when the engine named the document ID as the colliding key, and no two of the created ids differ only
     * in case, as those collide with each other.
     */
    private static function mayCreateAgain(CollisionException $collision): bool
    {
        return $collision->duplicate instanceof IdentifierException
            && \count(\array_change_key_case($collision->created)) === \count($collision->created);
    }

    /**
     * Run a locking read that no transaction encloses, and run it again after a deadlock or a serialization failure,
     * at most DEADLOCK_RETRIES times. A lock wait timeout is thrown at once, as it already waited the engine's limit.
     *
     * @template T
     *
     * @param  callable(): T  $read
     * @return T
     *
     * @throws Throwable
     */
    private function repeatOnDeadlock(callable $read): mixed
    {
        for ($attempt = 1; ; $attempt++) {
            try {
                return $read();
            } catch (ContentionException $error) {
                if ($attempt > self::DEADLOCK_RETRIES || ! \in_array($error->state, self::DEADLOCK_STATES, true)) {
                    throw $error;
                }

                \usleep(50_000 * $attempt);
            }
        }
    }

    /**
     * A copy of a given document for an attempt to write it, so that an attempt that runs again starts from the
     * document as given. Its operators are copied too, as preparing the write names each after its attribute.
     */
    private static function workingCopy(Document $document): Document
    {
        $copy = clone $document;
        foreach ($copy->getAttributes() as $key => $value) {
            if ($value instanceof Operator) {
                $copy->setAttribute($key, clone $value);
            }
        }

        return $copy;
    }

    /**
     * Leave each given document holding what was written of it: at once when the batch's transaction was the
     * outermost, else once the outermost transaction commits, so that a retried transaction writes the documents as
     * given again. A commit that cannot be confirmed, or a transaction begun on the adapter, whose commit the
     * database does not see, leaves them as given.
     *
     * @param  array<int|string, Document>  $given
     * @param  array<int|string, Document>  $working
     */
    private function returnWritten(array $given, array $working): void
    {
        $return = static function () use ($given, $working): void {
            foreach ($working as $key => $document) {
                $given[$key]->exchangeArray(\iterator_to_array(clone $document));
            }
        };

        $context = $this->getEventContext();
        if (isset($this->afterCommit[$context])) {
            $this->afterCommit[$context][] = static function (bool $confirmed) use ($return): void {
                if ($confirmed) {
                    $return();
                }
            };

            return;
        }

        if (! $this->adapter->inTransaction()) {
            $return();
        }
    }

    /**
     * Merge a document an upsert was given onto the stored document it updates, relate its related documents, and
     * prepare it for the adapter.
     *
     * @param  Document  $document  A copy of the given document, which this changes
     * @param  Document  $old  The stored document, or an empty one when the document is created
     * @param  Document  $row  The stored document with its relationships as stored, not populated
     * @param  array<string, int>  $internalKeys
     * @param  array<string, int>  $declaredKeys
     * @return Change|null The change to write, or null when the document leaves the stored one unchanged
     *
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws StructureException
     * @throws Throwable
     */
    private function prepareUpsert(
        Collection $collection,
        Document $document,
        Document $old,
        Document $row,
        array $internalKeys,
        array $declaredKeys,
        string $time,
        ?string $increase,
    ): ?Change {
        $document = $this->mergeUpsert($collection, $document, $old, $row, $internalKeys, $declaredKeys, $time, $increase);
        if ($document === null) {
            return null;
        }

        $hook = $this->relationshipHook;
        if ($hook?->isEnabled()) {
            $document = $this->silent(fn (): Document => $hook->afterDocumentCreate($collection, $document));
        }

        return new Change(
            old: $this->castBefore($collection, $old),
            new: $this->castBefore($collection, $document),
        );
    }

    /**
     * Merge a document an upsert was given onto the stored document it updates and check that the caller may write it
     * and that it is valid. Writes nothing.
     *
     * @param  Document  $document  A copy of the given document, which this changes
     * @param  Document  $old  The stored document, or an empty one when the document is created
     * @param  Document  $row  The stored document with its relationships as stored, not populated
     * @param  array<string, int>  $internalKeys
     * @param  array<string, int>  $declaredKeys
     * @return Document|null The encoded document to write, or null when it leaves the stored one unchanged
     *
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws StructureException
     * @throws Throwable
     */
    private function mergeUpsert(
        Collection $collection,
        Document $document,
        Document $old,
        Document $row,
        array $internalKeys,
        array $declaredKeys,
        string $time,
        ?string $increase,
    ): ?Document {
        if (! $old->isEmpty() && $old->getId() !== $document->getId()) {
            $document->setAttribute(Document::ID, $old->getId());
        }

        $document = $this->removeUnknownAttributes($collection, $document);
        $unchanged = $this->roundOperators($collection, $document);
        if (! $old->isEmpty()) {
            self::keepStored($document, $old, $unchanged);
        }

        $extracted = Operator::extractOperators($document->getArrayCopy());
        $updates = \array_diff_key($extracted['updates'], $internalKeys);

        $keepPermissions = true;
        if ($document->offsetExists(Document::PERMISSIONS)) {
            $stored = $old->getPermissions();
            $given = $document->getPermissions();
            \sort($stored);
            \sort($given);
            $keepPermissions = $stored === $given;
        }

        $changed = $old->isEmpty()
            || $extracted['operators'] !== []
            || ($increase ?? '') !== ''
            || ! $keepPermissions
            || self::changesStored($old, $updates, $internalKeys, $declaredKeys);

        // Checked before the unchanged skip below: otherwise a caller without permission could tell an unchanged
        // copy of a document it cannot read (skipped) from any other payload (refused), learning its contents
        if ($old->isEmpty()) {
            if (! $this->authorization->isValid(new Input(PermissionType::Create, $collection->getPermissionsByType(PermissionType::Create)))) {
                throw new AuthorizationException($this->authorization->getDescription());
            }
        } elseif (! $this->authorization->isValid(new Input(PermissionType::Update, \array_merge(
            $collection->getPermissionsByType(PermissionType::Update),
            ((bool) $collection->getAttribute('documentSecurity', false) ? $old->getPermissionsByType(PermissionType::Update) : [])
        )))) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        if (! $changed) {
            return null;
        }

        $updatedAt = $document->getUpdatedAt();
        $now = $old->isEmpty() ? $time : DateTime::nowAfter($old->getUpdatedAt() ?: null);

        $document
            ->setAttribute(Document::ID, empty($document->getId()) ? Id::unique() : $document->getId())
            ->setAttribute(Document::COLLECTION, $collection->getId())
            ->setAttribute(Document::UPDATED_AT, ($updatedAt === null || ! $this->datePreservation()->get()) ? $now : $updatedAt);

        if (! $this->sequencePreservation()->get()) {
            $document->removeAttribute(Document::SEQUENCE);
        }

        $createdAt = $document->getCreatedAt();
        if ($createdAt === null || ! $this->datePreservation()->get()) {
            $document->setAttribute(Document::CREATED_AT, $old->isEmpty() ? $time : $old->getCreatedAt());
        } else {
            $document->setAttribute(Document::CREATED_AT, $createdAt);
        }

        foreach ($collection->attributes() as $declared) {
            if (\array_key_exists($declared->key, (array) $document)) {
                continue;
            }
            if ($declared->required && $old->isEmpty()) {
                continue;
            }
            if ($declared->relationship !== null && ! $old->isEmpty()) {
                self::keepStoredRelationship($document, $row, $declared);

                continue;
            }
            $document->setAttribute(
                $declared->key,
                $old->getAttribute($declared->key, $declared->default)
            );
        }

        if ($keepPermissions) {
            $document->setAttribute(Document::PERMISSIONS, $old->getPermissions());
        }

        if ($this->adapter->hasSharedTables()) {
            if ($this->adapter->isTenantPerDocument()) {
                if ($document->getTenant() === null) {
                    throw new DatabaseException('Missing tenant. Tenant must be set when tenant per document is enabled.');
                }
                if (! $old->isEmpty() && $old->getTenant() !== $document->getTenant()) {
                    throw new DatabaseException('Tenant cannot be changed.');
                }
            } else {
                $document->setAttribute(Document::TENANT, $this->adapter->getTenant());
            }
        }

        $undecoded = self::undecoded($document, $row);
        $document = $this->encode($collection, $document)->setAttributes($undecoded);

        if ($this->validation()->get()) {
            $validator = new Structure(
                collection: $collection,
                profile: $this->profile(),
                currentDocument: $old->isEmpty() ? null : $old
            );

            if (! $validator->isValid($document)) {
                throw new StructureException($validator->getDescription());
            }
        }

        if (! $old->isEmpty()) {
            try {
                $oldUpdatedAt = new PhpDateTime($old->getUpdatedAt() ?? 'now');
            } catch (Exception $error) {
                throw new DatabaseException($error->getMessage(), $error->getCode(), $error);
            }

            $requestTimestamp = $this->requestTimestamp()->get();
            if ($requestTimestamp !== null && $oldUpdatedAt > $requestTimestamp) {
                throw new ConflictException('Document was updated after the request timestamp');
            }
        }

        return $document;
    }

    /**
     * Keep the links of a relationship an upsert leaves out as they are stored. The related documents of the stored
     * document were read without a lock, possibly from an older snapshot that cannot see them, so relating them
     * again could restore links a concurrent write replaced, or clear one it cannot read: a side that stores the
     * related id keeps the id its locked row stores, and a side that stores nothing is left out, so nothing is
     * related.
     *
     * @param  Document  $row  The locked row, with its relationships as stored, not populated
     */
    private static function keepStoredRelationship(Document $document, Document $row, Attribute $attribute): void
    {
        $relationship = $attribute->relationship;
        if ($relationship === null) {
            return;
        }

        $parent = $attribute->side === RelationshipSide::Parent;
        $storesKey = match ($relationship->type) {
            RelationshipType::OneToOne => $parent || $relationship->twoWay,
            RelationshipType::OneToMany => ! $parent,
            RelationshipType::ManyToOne => $parent,
            RelationshipType::ManyToMany => false,
        };
        if (! $storesKey) {
            return;
        }

        $document->setAttribute($attribute->key, $row->getAttribute($attribute->key));
    }

    /**
     * Whether an upsert's attributes differ from the stored document's. Omitted declared attributes keep their
     * stored values, so only omitted undeclared ones are removals. What was read of a value that does not decode only
     * equals itself: an empty value given for it replaces it.
     *
     * @param  array<string, mixed>  $updates
     * @param  array<string, int>  $internalKeys
     * @param  array<string, int>  $declaredKeys
     */
    private static function changesStored(Document $old, array $updates, array $internalKeys, array $declaredKeys): bool
    {
        $stored = $old->getAttributes();
        $undecoded = $old->getUndecoded();
        foreach ($updates as $key => $value) {
            $changed = isset($undecoded[$key])
                ? ! self::isAsRead(new Document([$key => $value]), $old, $key)
                : ($stored[$key] ?? null) != $value;
            if ($changed) {
                return true;
            }
        }

        foreach (\array_keys(\array_diff_key($stored, $internalKeys, $declaredKeys)) as $key) {
            if (! \array_key_exists($key, $updates)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Find the stored documents an upsert batch updates, in a bounded number of reads per tenant instead of one per
     * document. Read before the batch's transaction begins, so that on MySQL and MariaDB the transaction's first read
     * is the one locking the rows found, and its later reads see what was committed by then. Without $lock nothing
     * is locked: a locking read of an id that is not stored locks the gap it would be inserted into, and two batches
     * creating into the same gaps deadlock. With $lock the reads see the latest committed rows, also under the
     * snapshot of an enclosing transaction.
     *
     * @param  array<Document>  $documents
     * @return array<string, Document> The stored documents, by the upsertKey() of the document requesting each
     *
     * @throws Throwable
     */
    private function findDocumentsToUpsert(Collection $collection, array $documents, bool $lock): array
    {
        $perTenant = $this->hasSharedTables() && $this->isTenantPerDocument();

        $batches = [];
        foreach ($documents as $document) {
            $tenant = $perTenant ? $document->getTenant() : null;
            $key = $tenant === null ? '' : (string) $tenant;

            if (! isset($batches[$key])) {
                $batches[$key] = ['tenant' => $tenant, 'ids' => []];
            }

            $batches[$key]['ids'][] = $document->getId();
        }

        $size = $lock ? $this->lockSize() : \max(1, $this->maxQueryValues);

        $existing = [];
        foreach ($batches as $batch) {
            $ids = \array_values(\array_unique($batch['ids']));

            $stored = [];
            foreach (\array_chunk($ids, $size) as $chunk) {
                foreach ($this->readToUpsert($collection, Document::ID, $chunk, $batch['tenant'], $lock) as $document) {
                    $stored[$this->upsertKey($document)] = $document;
                }
            }

            if ($stored === []) {
                continue;
            }

            $missed = [];
            foreach ($ids as $id) {
                $key = $perTenant ? $batch['tenant'].':'.$id : $id;
                if (isset($stored[$key])) {
                    $existing[$key] = $stored[$key];
                } else {
                    $missed[$key] = $id;
                }
            }

            // The engine compares ids in its own collation, which can ignore case and accents: a request for
            // `ABC` then finds the stored `abc`, keyed under the stored spelling. The request would miss it,
            // be authorized as a create, and overwrite `abc` through the unique `_uid` conflict. Whether `abc`
            // was also requested exactly does not matter, so read the missed ids again on their own: any row
            // that comes back is a variant of one of them, and only then is each missed id looked up alone.
            // A variant is among the rows the batch already read, so a batch that read none has no variant.
            foreach (\array_chunk($missed, $size, true) as $chunk) {
                if ($this->readToUpsert($collection, Document::ID, \array_values($chunk), $batch['tenant'], $lock) === []) {
                    continue;
                }

                foreach ($chunk as $key => $id) {
                    $variant = $this->readToUpsert($collection, Document::ID, [$id], $batch['tenant'], $lock)[0] ?? null;
                    if ($variant instanceof Document) {
                        $existing[$key] = $variant;
                    }
                }
            }
        }

        return $existing;
    }

    /**
     * Lock the stored documents an upsert batch found until the transaction it runs in ends, and read them as
     * locked, to merge onto. The rows are locked by their sequences, in ascending order, so that two batches of the
     * same documents wait for each other instead of deadlocking, and a concurrent change of an id's spelling is kept.
     * A row gone since, replaced under its id, or renamed to another id is not matched, so its document is created.
     * Each matched row is given to the {@see Hook\Preimages} hooks once the transaction commits.
     *
     * @param  array<string, Document>  $stored  The stored documents, by the upsertKey() of the document requesting each
     * @return array<string, array{Document, Document}> Each locked stored document with its relationships populated,
     *                                                  and as stored, by the same keys
     *
     * @throws Throwable
     */
    private function lockDocumentsToUpsert(Collection $collection, array $stored): array
    {
        $perTenant = $this->hasSharedTables() && $this->isTenantPerDocument();

        $batches = [];
        foreach ($stored as $document) {
            $tenant = $perTenant ? $document->getTenant() : null;
            $key = $tenant === null ? '' : (string) $tenant;

            if (! isset($batches[$key])) {
                $batches[$key] = ['tenant' => $tenant, 'sequences' => []];
            }

            $batches[$key]['sequences'][] = (string) $document->getSequence();
        }

        $rows = [];
        $populated = [];
        foreach ($batches as $key => $batch) {
            $locked = [];
            $sequences = \array_values(\array_unique($batch['sequences']));
            \sort($sequences);
            foreach (\array_chunk($sequences, $this->lockSize()) as $chunk) {
                foreach ($this->skipRelationships(fn (): array => $this->readToUpsert($collection, Document::SEQUENCE, $chunk, $batch['tenant'], true)) as $document) {
                    $locked[$key."\0".$document->getSequence()] = $document;
                }
            }
            $rows += $locked;
            $populated += $this->populateToUpsert($collection, $locked, $batch['tenant']);
        }

        $existing = [];
        $replaced = [];
        foreach ($stored as $requested => $document) {
            $tenant = $perTenant ? $document->getTenant() : null;
            $key = $tenant === null ? '' : (string) $tenant;
            $locked = $key."\0".$document->getSequence();
            $row = $rows[$locked] ?? null;
            if ($row === null) {
                continue;
            }

            if ($row->getId() !== $document->getId()) {
                // Only the engine can tell another spelling of the id from another id
                $named = $this->skipRelationships(fn (): array => $this->readToUpsert($collection, Document::ID, [$document->getId()], $tenant, true));
                if (! \in_array((string) $row->getSequence(), \array_map(static fn (Document $found): string => (string) $found->getSequence(), $named), true)) {
                    continue;
                }
            }

            $existing[$requested] = [$populated[$locked], $row];
            $replaced[$key][$locked] = $row;
        }

        // Tenant by tenant, as the rows were locked
        foreach (\array_keys($batches) as $key) {
            $this->captureBatchPreimages($collection, \array_values($replaced[$key] ?? []));
        }

        return $existing;
    }

    /**
     * Copies of one tenant's locked rows with their relationships populated, as a read with relationships would hand
     * them back: with every related document, also one the caller cannot read, and of the tenant that holds the rows.
     *
     * @param  array<string, Document>  $rows
     * @return array<string, Document> The copies, by the same keys
     *
     * @throws Throwable
     */
    private function populateToUpsert(Collection $collection, array $rows, int|string|null $tenant): array
    {
        $copies = \array_map(static fn (Document $row): Document => clone $row, $rows);

        $hook = $this->relationshipHook;
        if ($copies === [] || $hook === null || $hook->isInBatchPopulation() || ! $hook->isEnabled() || self::relationshipAttributes($collection) === []) {
            return $copies;
        }

        $keys = \array_keys($copies);
        $documents = $this->readStoredFor($tenant, fn (): array => $hook->populateDocuments(\array_values($copies), $collection, $hook->getFetchDepth()));

        return \array_combine($keys, $documents);
    }

    /**
     * How many documents one locking read asks for.
     *
     * @return int<1, max>
     */
    private function lockSize(): int
    {
        return \max(1, \min(self::LOCK_BATCH_SIZE, $this->maxQueryValues));
    }

    /**
     * @param  list<string>  $values
     * @return array<Document>
     *
     * @throws Throwable
     */
    private function readToUpsert(Collection $collection, string $attribute, array $values, int|string|null $tenant, bool $lock): array
    {
        return $this->readStoredFor($tenant, fn (): array => $this->fetch($collection, [
            Query::equal($attribute, $values),
            Query::limit($this->maxQueryValues),
        ], PermissionType::Update, false, forUpdate: $lock));
    }

    /**
     * Run a read of what an upsert merges onto, whatever the caller may read, as the tenant that holds it.
     *
     * @param  Closure(): array<Document>  $read
     * @return array<Document>
     *
     * @throws Throwable
     */
    private function readStoredFor(int|string|null $tenant, Closure $read): array
    {
        $unrestricted = fn (): array => $this->authorization->skip(fn (): array => $this->silent(fn (): array => $this->skipQueryHooks($read)));

        return $this->hasSharedTables() && $this->isTenantPerDocument() ? $this->withTenant($tenant, $unrestricted) : $unrestricted();
    }

    /**
     * Identity of a document within one upsert batch. Two tenants may hold the
     * same document id, so the tenant is part of the key whenever a batch can
     * span tenants.
     */
    private function upsertKey(Document $document): string
    {
        return $this->hasSharedTables() && $this->isTenantPerDocument()
            ? $document->getTenant().':'.$document->getId()
            : $document->getId();
    }

    /**
     * Increase a document attribute by a value
     *
     * @param  string  $collection  The collection ID
     * @param  string  $id  The document ID
     * @param  string  $attribute  The attribute to increase
     * @param  int|float|string  $value  The value to increase the attribute by, a number greater than 0; on an integer
     *                                   attribute it is rounded half away from zero, and below a half changes nothing
     * @param  int|float|string|null  $max  The maximum value the attribute can reach after the increase, null means no
     *                                      limit; floored on an integer attribute
     *
     * @throws AuthorizationException
     * @throws DatabaseException
     * @throws LimitException
     * @throws NotFoundException
     * @throws TypeException
     * @throws Throwable
     */
    public function increaseDocumentAttribute(
        string $collection,
        string $id,
        string $attribute,
        int|float|string $value = 1,
        int|float|string|null $max = null
    ): Document {
        $this->assertPositiveChange($value);

        $collection = $this->silent(fn () => $this->getCollection($collection));
        $numericAttribute = $this->numericAttribute($collection, $attribute);
        $declared = $numericAttribute ?? $this->declaredAttribute($collection, $attribute);

        if ($this->isDeclaredInteger($declared)) {
            $value = Rounding::HalfAwayFromZero->round($value);
            $this->assertIntegerChange($value);
            if ($max !== null) {
                $max = $this->integerBound(Rounding::Floor->round($max), 'Max');
            }
        }
        $max = $this->tighterMaximum($max, $declared);

        $cacheTarget = $collection->getId() === self::METADATA
            ? new Document([Document::ID => $id, Document::COLLECTION => self::METADATA])
            : $collection->getId();
        $document = $this->withMutation(Event::DocumentIncrease, $cacheTarget, function () use ($collection, $id, $attribute, $value, $max, $numericAttribute) {
            /** @var Document $document */
            $document = $this->authorization->skip(fn () => $this->silent(fn () => $this->skipQueryHooks(fn () => $this->readDocument($collection, $id, forUpdate: true)))); // Skip ensures user does not need read permission for this

            if ($document->isEmpty()) {
                throw new NotFoundException('Document not found');
            }

            if ($collection->getId() !== self::METADATA) {
                $documentSecurity = $collection->getAttribute('documentSecurity', false);

                if (! $this->authorization->isValid(new Input(PermissionType::Update, \array_merge(
                    $collection->getPermissionsByType(PermissionType::Update),
                    ((bool) $documentSecurity ? $document->getPermissionsByType(PermissionType::Update) : [])
                )))) {
                    throw new AuthorizationException($this->authorization->getDescription());
                }
            }

            if ($value === 0) {
                return $document;
            }

            $attributeExists = $document->offsetExists($attribute);
            $currentVal = $document->getAttribute($attribute);
            if ($numericAttribute instanceof Attribute) {
                $result = $this->getNumericResult($numericAttribute, $currentVal, $value, true);
            } else {
                if (! $attributeExists) {
                    $currentVal = 0;
                }
                if (! \is_int($currentVal) && ! \is_float($currentVal)) {
                    throw new TypeException('Attribute value must be numeric.');
                }
                $result = $currentVal + $this->getNativeNumber($value);
            }
            $exceedsMaximum = ! \is_null($max) && (
                $numericAttribute?->isInteger() === true
                    ? BigInt::compare($result, $max) > 0
                    : $result > $max
            );
            if ($exceedsMaximum) {
                throw new LimitException('Attribute value exceeds maximum limit: '.$max);
            }

            $time = DateTime::nowAfter($document->getUpdatedAt());
            $updatedAt = $document->getUpdatedAt();
            $updatedAt = (empty($updatedAt) || ! $this->datePreservation()->get()) ? $time : DateTime::setTimezone($updatedAt);
            $storedMaximum = null;
            if ($max !== null) {
                $storedMaximum = $numericAttribute?->isInteger() === true
                    ? BigInt::subtract($max, $value)
                    : $this->getNativeNumber($max) - $this->getNativeNumber($value);
            }

            $increased = $this->adapter->increaseDocumentAttribute(
                $collection,
                $id,
                $attribute,
                $numericAttribute?->isInteger() === true
                    ? BigInt::toNative($value)
                    : $this->getNativeNumber($value),
                $updatedAt,
                max: $storedMaximum
            );
            if (! $increased && $storedMaximum !== null) {
                throw new LimitException('Attribute value exceeds maximum limit: '.$max);
            }

            $this->purgeCachedDocumentInternal($collection->getId(), $id);
            $this->queueDocumentPurge($collection->getId(), $id);

            return $document->setAttribute($attribute, $result);
        });

        $listeners = $this->listens(Event::DocumentIncrease);
        if ($listeners !== [] && $value !== 0) {
            $this->dispatch(new Event\Document\Increased($collection->getId(), $document, $attribute), $listeners);
        }

        return $document;
    }

    /**
     * @throws TypeException
     */
    private function assertPositiveChange(int|float|string $value): void
    {
        if (! \is_numeric($value) || (\is_string($value) && BigInt::isIntegerString($value)
            ? BigInt::compare($value, 0) <= 0
            : (float) $value <= 0)) {
            throw new TypeException('Value must be numeric and greater than 0');
        }
    }

    /**
     * Decrease a document attribute by a value.
     *
     * @param  string  $collection  The collection identifier
     * @param  string  $id  The document identifier
     * @param  string  $attribute  The attribute to decrease
     * @param  int|float|string  $value  The value to decrease the attribute by, a number greater than 0; on an integer
     *                                   attribute it is rounded half away from zero, and below a half changes nothing
     * @param  int|float|string|null  $min  The minimum value the attribute can reach, null means no limit; ceiled on an
     *                                      integer attribute
     * @return Document The updated document
     *
     * @throws AuthorizationException
     * @throws DatabaseException
     * @throws TypeException When $value is not a number greater than 0
     */
    public function decreaseDocumentAttribute(
        string $collection,
        string $id,
        string $attribute,
        int|float|string $value = 1,
        int|float|string|null $min = null
    ): Document {
        $this->assertPositiveChange($value);

        $collection = $this->silent(fn () => $this->getCollection($collection));

        $numericAttribute = $this->numericAttribute($collection, $attribute);
        $declared = $numericAttribute ?? $this->declaredAttribute($collection, $attribute);

        if ($this->isDeclaredInteger($declared)) {
            $value = Rounding::HalfAwayFromZero->round($value);
            $this->assertIntegerChange($value);
            if ($min !== null) {
                $min = $this->integerBound(Rounding::Ceil->round($min), 'Min');
            }
        }
        $min = $this->tighterMinimum($min, $declared);

        $cacheTarget = $collection->getId() === self::METADATA
            ? new Document([Document::ID => $id, Document::COLLECTION => self::METADATA])
            : $collection->getId();
        $document = $this->withMutation(Event::DocumentDecrease, $cacheTarget, function () use ($collection, $id, $attribute, $value, $min, $numericAttribute) {
            /** @var Document $document */
            $document = $this->authorization->skip(fn () => $this->silent(fn () => $this->skipQueryHooks(fn () => $this->readDocument($collection, $id, forUpdate: true)))); // Skip ensures user does not need read permission for this

            if ($document->isEmpty()) {
                throw new NotFoundException('Document not found');
            }

            if ($collection->getId() !== self::METADATA) {
                $documentSecurity = $collection->getAttribute('documentSecurity', false);

                if (! $this->authorization->isValid(new Input(PermissionType::Update, \array_merge(
                    $collection->getPermissionsByType(PermissionType::Update),
                    ((bool) $documentSecurity ? $document->getPermissionsByType(PermissionType::Update) : [])
                )))) {
                    throw new AuthorizationException($this->authorization->getDescription());
                }
            }

            if ($value === 0) {
                return $document;
            }

            $attributeExists = $document->offsetExists($attribute);
            $currentDecVal = $document->getAttribute($attribute);
            if ($numericAttribute instanceof Attribute) {
                $result = $this->getNumericResult($numericAttribute, $currentDecVal, $value, false);
            } else {
                if (! $attributeExists) {
                    $currentDecVal = 0;
                }
                if (! \is_int($currentDecVal) && ! \is_float($currentDecVal)) {
                    throw new TypeException('Attribute value must be numeric.');
                }
                $result = $currentDecVal - $this->getNativeNumber($value);
            }
            $belowMinimum = ! \is_null($min) && (
                $numericAttribute?->isInteger() === true
                    ? BigInt::compare($result, $min) < 0
                    : $result < $min
            );
            if ($belowMinimum) {
                throw new LimitException('Attribute value exceeds minimum limit: '.$min);
            }

            $time = DateTime::nowAfter($document->getUpdatedAt());
            $updatedAt = $document->getUpdatedAt();
            $updatedAt = (empty($updatedAt) || ! $this->datePreservation()->get()) ? $time : DateTime::setTimezone($updatedAt);
            $storedMinimum = null;
            if ($min !== null) {
                $storedMinimum = $numericAttribute?->isInteger() === true
                    ? BigInt::add($min, $value)
                    : $this->getNativeNumber($min) + $this->getNativeNumber($value);
            }

            $decreased = $this->adapter->increaseDocumentAttribute(
                $collection,
                $id,
                $attribute,
                $numericAttribute?->isInteger() === true
                    ? BigInt::negate($value)
                    : $this->getNativeNumber($value) * -1,
                $updatedAt,
                min: $storedMinimum
            );
            if (! $decreased && $storedMinimum !== null) {
                throw new LimitException('Attribute value exceeds minimum limit: '.$min);
            }

            $this->purgeCachedDocumentInternal($collection->getId(), $id);
            $this->queueDocumentPurge($collection->getId(), $id);

            return $document->setAttribute($attribute, $result);
        });

        $listeners = $this->listens(Event::DocumentDecrease);
        if ($listeners !== [] && $value !== 0) {
            $this->dispatch(new Event\Document\Decreased($collection->getId(), $document, $attribute), $listeners);
        }

        return $document;
    }

    /**
     * Also fires Event::DocumentUpdate for each document on the other side of a two-way
     * relationship that the delete changed, after Event::DocumentDelete. See
     * Hook\Relationships::beforeDocumentDelete() for which documents those are, their shape
     * and their trust level.
     *
     * @param  string  $collection  The collection identifier
     * @param  string  $id  The document identifier
     * @return bool True if the document was deleted successfully
     *
     * @throws AuthorizationException
     * @throws ConflictException
     * @throws DatabaseException
     * @throws RestrictedException
     */
    public function deleteDocument(string $collection, string $id): bool
    {
        $collection = $this->silent(fn () => $this->getCollection($collection));

        $cacheTarget = $collection->getId() === self::METADATA
            ? new Document([Document::ID => $id, Document::COLLECTION => self::METADATA])
            : $collection->getId();
        $updateListeners = $this->listens(Event::DocumentUpdate);
        $report = $updateListeners !== [];
        $changed = [];
        $deleted = $this->withMutation(Event::DocumentDelete, $cacheTarget, function () use ($collection, $id, $report, &$changed): ?Document {
            $changed = [];
            $document = $this->authorization->skip(fn () => $this->silent(
                fn () => $this->skipQueryHooks(fn () => $this->readDocument($collection, $id, forUpdate: true))
            ));

            if ($document->isEmpty()) {
                return null;
            }

            if ($collection->getId() !== self::METADATA) {
                $documentSecurity = $collection->getAttribute('documentSecurity', false);

                if (! $this->authorization->isValid(new Input(PermissionType::Delete, [
                    ...$collection->getPermissionsByType(PermissionType::Delete),
                    ...($documentSecurity ? $document->getPermissionsByType(PermissionType::Delete) : []),
                ]))) {
                    throw new AuthorizationException($this->authorization->getDescription());
                }
            }

            try {
                $oldUpdatedAt = new PhpDateTime($document->getUpdatedAt() ?? 'now');
            } catch (Exception $e) {
                throw new DatabaseException($e->getMessage(), $e->getCode(), $e);
            }

            $requestTimestamp = $this->requestTimestamp()->get();
            if ($requestTimestamp !== null && $oldUpdatedAt > $requestTimestamp) {
                throw new ConflictException('Document was updated after the request timestamp');
            }

            if ($this->relationshipHook?->isEnabled()) {
                $changed = $this->silent(fn () => $this->relationshipHook->beforeDocumentDelete($collection, $document, $report));
            }

            // The stored id, which an engine that matches ids case-insensitively may spell differently from $id
            $result = $this->authorization->skip(fn () => $this->adapter->deleteDocument($collection, $document->getId()));

            $this->purgeCachedDocumentInternal($collection->getId(), $id);
            if ($document->getId() !== $id) {
                $this->purgeCachedDocumentInternal($collection->getId(), $document->getId());
            }

            if ($result) {
                $this->queueDocumentPurge($collection->getId(), $document->getId());
            }

            return $result ? $document : null;
        });

        if ($deleted === null) {
            return false;
        }

        $this->dispatchDeleted($collection->getId(), $deleted, $changed, $updateListeners);

        return true;
    }

    /**
     * The delete's transaction has returned, so a failing hook cannot undo it: every event still
     * fires, and the first failure reaches the caller once they have.
     *
     * @param  list<Document>  $changed
     * @param  list<Lifecycle>  $updateListeners  The hooks the related documents' updates are dispatched to
     */
    private function dispatchDeleted(string $collection, Document $document, array $changed, array $updateListeners): void
    {
        $failure = null;

        try {
            $listeners = $this->listens(Event::DocumentDelete);
            if ($listeners !== []) {
                $this->dispatch(new Event\Document\Deleted($collection, $document), $listeners);
            }
        } catch (Throwable $error) {
            $failure = $error;
        }

        foreach ($updateListeners === [] ? [] : $changed as $related) {
            try {
                $this->dispatch(new Event\Document\Updated($related->getCollection(), $related), $updateListeners);
            } catch (Throwable $error) {
                $failure ??= $error;
            }
        }

        if ($failure !== null) {
            throw $failure;
        }
    }

    /**
     * Deletes all documents which match the given queries, respecting relationship onDelete options.
     *
     * Each batch deletes only the documents that still match the filters when it is deleted: a document another write
     * changed after it was found, so that it no longer matches, is kept, and is neither counted, handed to $onNext nor
     * cascaded. A limit counts the documents found, kept ones included. Without a transaction, as on a standalone
     * MongoDB server, a document changed between the check and the delete is kept the same way, but its cascade may
     * already have run, and a document another deleter removed meanwhile is counted as deleted by this call.
     *
     * Each batch commits on its own, so a batch that fails leaves the batches before it deleted; they were handed to
     * $onNext and Event::DocumentsDelete reports them when the failure is a contention. In a transaction begun with
     * startTransaction(), a batch that fails with a contention is retried in its savepoint, which on MySQL and MariaDB
     * reads the transaction's snapshot again and fails the same way; a MongoDB replica set has no savepoints, so the
     * batch is not retried and its partial delete stays in the transaction. Either way, roll the whole transaction
     * back and run it again.
     *
     * @param  string  $collection  The collection identifier
     * @param  array<Query>  $queries  Queries to filter documents for deletion
     * @param  int  $batchSize  Number of documents per batch deletion, at most BATCH_SIZE
     * @param  (callable(Document $document, ?Document $previous): void)|null  $onNext  Given each deleted document once its
     *                                                                                  batch is deleted: the stored document,
     *                                                                                  and as $previous a copy of it; an
     *                                                                                  exception it throws aborts the call
     * @return int The number of documents deleted
     *
     * @throws AuthorizationException
     * @throws DatabaseException
     * @throws LimitException When $batchSize is above BATCH_SIZE
     * @throws QueryException
     * @throws RestrictedException
     * @throws ContentionException When documents keep changing between the check and the delete of a batch, in a
     *                               transaction
     * @throws Throwable
     */
    public function deleteDocuments(
        string $collection,
        array $queries = [],
        int $batchSize = self::BATCH_SIZE,
        ?callable $onNext = null,
    ): int {
        $batchSize = self::batchSize($batchSize);

        $this->rejectJoins($queries, 'Join queries are not supported for bulk deletes');

        if ($this->adapter->hasSharedTables() && empty($this->adapter->getTenant())) {
            throw new DatabaseException('Missing tenant. Tenant must be set when table sharing is enabled.');
        }

        $collection = $this->silent(fn () => $this->getCollection($collection));

        $documentSecurity = $collection->getAttribute('documentSecurity', false);
        $skipAuth = $this->authorization->isValid(new Input(PermissionType::Delete, $collection->getPermissionsByType(PermissionType::Delete)));

        if (! $skipAuth && ! $documentSecurity && $collection->getId() !== self::METADATA) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        $this->checkQueryTypes($queries);
        $queries = $this->withoutRelationshipQueries($queries);

        if ($this->validation()->get()) {
            $validator = $this->getQueriesValidator($collection, $queries);

            if (! $validator->isValid($queries)) {
                throw new QueryException($validator->getDescription());
            }
        }

        $parsed = Query::groupByType($queries);
        $limit = $parsed->limit;
        $cursor = $parsed->cursor;

        if (! empty($cursor) && $cursor->getCollection() !== $collection->getId()) {
            throw new DatabaseException('Cursor document must be from the same Collection.');
        }

        $originalLimit = $limit;
        $last = $cursor;
        $found = 0;
        $modified = 0;
        $enclosed = $this->adapter->inTransaction();

        while (true) {
            if ($limit && $limit < $batchSize && $limit > 0) {
                $batchSize = $limit;
            } elseif (! empty($limit)) {
                $limit -= $batchSize;
            }

            $new = [
                Query::limit($batchSize),
            ];

            if (! empty($last)) {
                $new[] = Query::cursorAfter($last);
            }

            /**
             * @var array<Document> $batch
             */
            $batch = $this->silent(fn () => $this->skipQueryHooks(fn () => $this->fetch(
                $collection,
                array_merge($new, $queries),
                PermissionType::Delete,
                false,
            )));

            if (empty($batch)) {
                break;
            }

            $cacheTarget = $collection->getId() === self::METADATA ? $batch : $collection->getId();
            try {
                $deleted = $this->withMutation(Event::DocumentsDelete, $cacheTarget, fn (): array => $this->deleteBatch($collection, $batch, $parsed));
            } catch (ContentionException $error) {
                if ($modified > 0 && ! $enclosed) {
                    $this->announceBatchDeleted($collection, $modified);
                }

                throw $error;
            }

            foreach ($deleted as $document) {
                if ($onNext !== null) {
                    $onNext($document, clone $document);
                }
                $modified++;
            }

            $found += \count($batch);

            if (count($batch) < $batchSize) {
                break;
            } elseif ($originalLimit && $found >= $originalLimit) {
                break;
            }

            $last = \end($batch);
        }

        $this->announceBatchDeleted($collection, $modified);

        return $modified;
    }

    private function announceBatchDeleted(Collection $collection, int $modified): void
    {
        $listeners = $this->listens(Event::DocumentsDelete);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\BatchDeleted($collection->getId(), $modified), $listeners);
        }
    }

    /**
     * Delete the documents of a batch deleteDocuments() found that still match its filters, in the transaction the
     * caller runs it in, and return them.
     *
     * A document whose filters are all on its immutable sequence still matches, so such a batch is not read again.
     * The adapter's count is only a hint: when it is short, the batch's documents still stored are read, and one that
     * is still stored changed between the read and the delete. In a transaction the batch then fails with a
     * contention the transaction retries; without one, as on a standalone MongoDB server, the documents still stored
     * are left out, a document another deleter removed meanwhile is reported as deleted by this call, and a cascade
     * that already ran for a kept document stays, so cascades are best-effort there.
     *
     * @param  array<Document>  $batch
     * @return array<Document>
     *
     * @throws ConflictException
     * @throws ContentionException
     * @throws DatabaseException
     * @throws QueryException
     * @throws TimeoutException
     * @throws Exception
     */
    private function deleteBatch(Collection $collection, array $batch, ParsedQuery $parsed): array
    {
        $filters = [];
        $documents = self::onSequenceOnly($parsed->filters) ? $batch : $this->stillMatching($collection, $batch, $parsed, $filters);

        $sequences = [];
        $permissionIds = [];

        foreach ($documents as $document) {
            $sequence = $document->getSequence();
            if ($sequence !== null) {
                $sequences[] = $sequence;
            }
            if (! empty($document->getPermissions())) {
                $permissionIds[] = $document->getId();
            }

            if ($this->relationshipHook?->isEnabled()) {
                $this->silent(fn () => $this->relationshipHook->beforeDocumentDelete(
                    $collection,
                    $document
                ));
            }

            try {
                $oldUpdatedAt = new PhpDateTime($document->getUpdatedAt() ?? 'now');
            } catch (Exception $error) {
                throw new DatabaseException($error->getMessage(), $error->getCode(), $error);
            }

            $requestTimestamp = $this->requestTimestamp()->get();
            if ($requestTimestamp !== null && $oldUpdatedAt > $requestTimestamp) {
                throw new ConflictException('Document was updated after the request timestamp');
            }
        }

        if ($documents === []) {
            return [];
        }

        $this->captureBatchPreimages($collection, $documents);

        if ($filters === []) {
            $this->adapter->deleteDocuments($collection, $sequences, $permissionIds);
        } elseif ($this->adapter->deleteDocumentsMatching($collection, $sequences, $permissionIds, $filters) < \count($sequences)) {
            $removed = $this->withoutStored($collection, $documents);
            if (\count($removed) < \count($documents)) {
                if ($this->adapter->inTransaction()) {
                    throw new ContentionException('Documents were changed while they were being deleted');
                }

                $documents = $removed;
            }
        }

        foreach ($documents as $document) {
            $this->withDocumentTenant(
                $document,
                fn () => $this->advanceCollectionCacheEpoch($collection->getId(), $document->getId())
            );
        }

        $this->queueDocumentPurges($collection->getId(), $documents);

        return $documents;
    }

    /**
     * Whether every filter, and every filter nested in one, is on the sequence, which no write changes.
     *
     * @param  array<Query>  $filters
     */
    private static function onSequenceOnly(array $filters): bool
    {
        foreach ($filters as $filter) {
            if ($filter->isNested()) {
                /** @var array<Query> $nested */
                $nested = $filter->getValues();
                if (! self::onSequenceOnly($nested)) {
                    return false;
                }
            } elseif ($filter->getAttribute() !== Document::SEQUENCE) {
                return false;
            }
        }

        return true;
    }

    /**
     * @param  array<Document>  $documents
     * @return list<Document>
     *
     * @throws DatabaseException
     * @throws QueryException
     * @throws TimeoutException
     * @throws Exception
     */
    private function withoutStored(Collection $collection, array $documents): array
    {
        $sequences = [];
        foreach ($documents as $document) {
            $sequences[] = (string) $document->getSequence();
        }

        $queries = [Query::equal(Document::SEQUENCE, $sequences), Query::limit(\count($sequences))];

        /** @var array<Document> $stored */
        $stored = $this->silent(fn () => $this->skipQueryHooks(fn () => $this->skipValidation(fn () => $this->skipRelationships(
            fn () => $this->authorization->skip(fn () => $this->fetch($collection, $queries, PermissionType::Delete, false))
        ))));

        $storedSequences = [];
        foreach ($stored as $document) {
            $storedSequences[(string) $document->getSequence()] = true;
        }

        return \array_values(\array_filter(
            $documents,
            static fn (Document $document): bool => ! isset($storedSequences[(string) $document->getSequence()]),
        ));
    }

    /**
     * The documents of a batch deleteDocuments() found that still match its queries, read again in the transaction
     * that deletes them, in the order they were found, with the filters as the adapter applies them.
     *
     * @param  array<Document>  $batch
     * @param  array<Query>  $filters
     * @param-out array<Query>  $filters
     * @return list<Document>
     *
     * @throws DatabaseException
     * @throws QueryException
     * @throws TimeoutException
     * @throws Exception
     */
    private function stillMatching(Collection $collection, array $batch, ParsedQuery $parsed, array &$filters): array
    {
        $filters = [];
        $sequences = [];
        foreach ($batch as $document) {
            $sequence = $document->getSequence();
            if ($sequence !== null) {
                $sequences[] = $sequence;
            }
        }

        if ($sequences === []) {
            return [];
        }

        $queries = [
            Query::equal(Document::SEQUENCE, $sequences),
            Query::limit(\count($sequences)),
            ...$parsed->selections,
            ...$parsed->filters,
        ];

        /** @var array{array<Document>, array<Query>|null} $read */
        $read = $this->silent(fn () => $this->skipQueryHooks(fn () => $this->skipValidation(function () use ($collection, $queries): array {
            $documents = $this->fetch($collection, $queries, PermissionType::Delete, false, $adapterQueries);

            return [$documents, $adapterQueries];
        })));
        [$current, $adapterQueries] = $read;

        if ($adapterQueries !== null) {
            $filters = Query::groupByType($adapterQueries)->filters;
        }

        $matching = [];
        foreach ($current as $document) {
            $matching[(string) $document->getSequence()] = $document;
        }

        $documents = [];
        foreach ($sequences as $sequence) {
            if (isset($matching[$sequence])) {
                $documents[] = $matching[$sequence];
            }
        }

        return $documents;
    }

    /**
     * Cleans all of the collection's documents from the cache and all related cached documents.
     */
    public function purgeCachedCollection(string $collection): void
    {
        if ($collection === self::METADATA) {
            $this->purgeCachedDefinitions();
            $this->queryCache?->invalidateCollection($this->getQueryCacheScope(), $collection);

            return;
        }

        [$collectionKey] = $this->getCacheKeys($collection);

        $this->advanceDocumentCacheEpoch($collectionKey, $this->getDefinitionCacheKey($collection));
        $this->queryCache?->invalidateCollection($this->getQueryCacheScope(), $collection);
    }

    /**
     * Invalidate a collection's cached documents after a schema change committed. The write to its definition already
     * retired them before the commit, so a failure here leaves nothing stale and is not the caller's: it is logged.
     */
    private function purgeCommittedCollection(string $collection): void
    {
        if ($collection === self::METADATA) {
            $this->withRetries(fn () => $this->purgeCachedCollection($collection));

            return;
        }

        [$collectionKey] = $this->getCacheKeys($collection);
        try {
            $this->withRetries(fn () => $this->advanceDocumentCacheEpoch($collectionKey, $this->getDefinitionCacheKey($collection)));
        } catch (Throwable $error) {
            Console::warning("Warning: Failed to invalidate the cached documents of '{$collection}' after its schema change: ".$error->getMessage());
        }

        $this->withRetries(fn () => $this->queryCache?->invalidateCollection($this->getQueryCacheScope(), $collection));
    }

    /**
     * Purge a document's cache slot, and once more after the open invalidation scope ends. A write whose purge
     * cannot be confirmed blocks its collection's epoch instead, before it commits, so the document cached
     * before it is never served again; only when that fails too is the write refused.
     *
     * @throws Exception
     */
    protected function purgeCachedDocumentInternal(string $collectionId, ?string $id): bool
    {
        if ($id === null) {
            return true;
        }

        [$collectionKey, $documentKey] = $this->getCacheBaseKeys($collectionId, $id);

        $context = $this->getEventContext();
        if (isset($this->documentCachePurges[$context])) {
            $this->documentCachePurges[$context][$documentKey] = $collectionKey;
            if ($collectionId !== self::METADATA) {
                $this->documentCacheDefinitions[$context][$collectionKey] = $this->getDefinitionCacheKey($collectionId);
            }
        }
        if ($collectionId === self::METADATA && $id !== self::METADATA && isset($this->documentCacheMutations[$context])) {
            $this->advanceDocumentCacheEpoch($this->getCacheBaseKeys($id)[0], $documentKey);
        }
        if (isset($this->transactionWrites[$context])) {
            $this->transactionWrites[$context][\strtolower($documentKey)] = true;
            unset(
                $this->transactionDefinitions[$context][\strtolower($documentKey)],
                $this->definitionRefills[$context][\strtolower($documentKey)],
            );
        }

        $scoped = $collectionId !== self::METADATA && isset($this->documentCacheMutations[$context]);
        try {
            if ($scoped && isset($this->documentCacheMutations[$context][$collectionKey])) {
                $this->cache->purge($documentKey);
            } else {
                $this->withRetries(fn () => $this->cache->purge($documentKey));
            }
        } catch (Throwable $error) {
            if (! $scoped) {
                if (! isset($this->documentCachePurges[$context])) {
                    $this->repeatPurge($documentKey, $collectionKey, $collectionId === self::METADATA ? '' : $this->getDefinitionCacheKey($collectionId));
                }

                throw $error;
            }

            $this->advanceDocumentCacheEpoch($collectionKey, $this->getDefinitionCacheKey($collectionId));
        }

        return true;
    }

    /**
     * A batch write retires the documents of their collection at once; a batch write to `_metadata`
     * purges each definition it wrote instead, as a cached definition is checked against no epoch.
     */
    private function advanceCollectionCacheEpoch(string $collectionId, string $documentId): bool
    {
        if ($collectionId === self::METADATA) {
            return $this->purgeCachedDocumentInternal(self::METADATA, $documentId);
        }

        [$collectionKey] = $this->getCacheBaseKeys($collectionId);

        return $this->advanceDocumentCacheEpoch($collectionKey, $this->getDefinitionCacheKey($collectionId));
    }

    /**
     * The cache key of a collection's definition, which carries the epoch its documents are cached under.
     */
    private function getDefinitionCacheKey(string $collectionId): string
    {
        return $this->getCacheBaseKeys(self::METADATA, $collectionId)[1];
    }

    /**
     * Cached definitions are checked against no epoch, so each one the database lists is purged.
     */
    private function purgeCachedDefinitions(): void
    {
        $this->silent(fn () => $this->authorization->skip(function (): void {
            foreach ($this->cursor(self::METADATA, batchSize: 25) as $definition) {
                $this->cache->purge($this->getDefinitionCacheKey($definition->getId()));
            }
        }));
    }

    /**
     * Purge the documents a transaction wrote once it has committed or rolled back. A reader
     * outside the transaction may have cached the pre-commit row after the purge inside it, so
     * when this purge fails the collection's epoch is retired instead, which no such fill survives.
     * A collection definition has no epoch of its own, so its failed purge is the one thrown. What
     * neither step reached is purged again once the cache answers.
     *
     * @param  array<string, string>  $documents  Collection keys by document key
     */
    protected function purgeWrittenDocuments(array $documents): void
    {
        $definitions = $this->documentCacheDefinitions[$this->getEventContext()] ?? [];
        $failure = null;
        $retired = [];
        $reachable = true;
        foreach ($documents as $documentKey => $collectionKey) {
            if (isset($retired[$collectionKey])) {
                continue;
            }
            try {
                if ($reachable) {
                    $this->withRetries(fn () => $this->cache->purge($documentKey));
                } else {
                    $this->cache->purge($documentKey);
                }
            } catch (Throwable $error) {
                $reachable = false;
                if (! isset($definitions[$collectionKey])) {
                    $failure ??= $error;
                    $this->repeatPurge($documentKey, $collectionKey, '');

                    continue;
                }
                try {
                    $this->advanceDocumentCacheEpoch($collectionKey, $definitions[$collectionKey]);
                    $retired[$collectionKey] = true;
                } catch (Throwable) {
                    $failure ??= $error;
                    $this->repeatPurge($documentKey, $collectionKey, $definitions[$collectionKey]);
                }
            }
        }

        if ($failure !== null) {
            throw $failure;
        }
    }

    private function repeatPurge(string $documentKey, string $collectionKey, string $definitionKey): void
    {
        if (! $this->cache->supportsVersioning()) {
            return;
        }

        Repeater::add(new Unpurged($this->cache, $documentKey, $collectionKey, $definitionKey, $this->cacheWriterTimeout, \time()));
    }

    /**
     * Current CAS identity, or a blocked state while writers are registered. A state that cannot be read has neither:
     * no writer was seen, so it must not be cached as a block.
     */
    private function loadDocumentCacheState(string $collectionKey): Epoch
    {
        if (! $this->cache->supportsVersioning()) {
            return new Epoch(blockedAt: \time());
        }
        try {
            return (new Mutation($this->cache))->read($collectionKey, $this->cacheWriterTimeout);
        } catch (Throwable $error) {
            Console::warning('Warning: Failed to load document cache epoch: '.$error->getMessage());

            return new Epoch();
        }
    }

    /**
     * A write's token, which records when it was created so a later activation can tell an abandoned write.
     */
    private function createDocumentCacheToken(): string
    {
        return \time().'.'.\bin2hex(\random_bytes(16));
    }

    private function advanceDocumentCacheEpoch(string $collectionKey, string $definitionKey): bool
    {
        $context = $this->getEventContext();
        if (isset($this->documentCacheMutations[$context][$collectionKey])) {
            return true;
        }

        $token = $this->createDocumentCacheToken();
        if (! $this->blockDocumentCacheEpoch($collectionKey, $token, $definitionKey)) {
            return true;
        }

        if (isset($this->documentCacheMutations[$context])) {
            $this->documentCacheMutations[$context][$collectionKey] = $token;
            $this->documentCacheDefinitions[$context][$collectionKey] = $definitionKey;

            return true;
        }

        $this->activateDocumentCacheEpoch($collectionKey, $token, $definitionKey);

        return true;
    }

    /** Register before writing, then retire the definition carrying the old epoch. */
    private function blockDocumentCacheEpoch(string $collectionKey, string $token, string $definitionKey): bool
    {
        if (! $this->cache->supportsVersioning()) {
            return false;
        }
        $this->withRetries(fn () => (new Mutation($this->cache))->begin($collectionKey, $token, $this->cacheWriterTimeout));
        $this->withRetries(fn () => $this->purgeCachedDefinition($definitionKey));

        return true;
    }

    private function purgeCachedDefinition(string $definitionKey): void
    {
        if ($definitionKey !== '') {
            $this->cache->purge($definitionKey);
        }
    }

    /**
     * @param  array<string, string>  $tokens
     */
    protected function activateDocumentInvalidation(array $tokens): void
    {
        $context = $this->getEventContext();
        $definitions = $this->documentCacheDefinitions[$context] ?? [];
        unset($this->documentCacheDefinitions[$context]);

        $failure = null;
        foreach ($tokens as $collectionKey => $token) {
            try {
                $this->activateDocumentCacheEpoch($collectionKey, $token, $definitions[$collectionKey] ?? '');
            } catch (Throwable $error) {
                $failure ??= $error;
            }
        }

        if ($failure !== null) {
            throw $failure;
        }
    }

    /** Completion always changes the identity, even if eviction lost this registration. */
    private function activateDocumentCacheEpoch(string $collectionKey, string $token, string $definitionKey): void
    {
        try {
            $this->withRetries(fn () => (new Mutation($this->cache))->finish($collectionKey, $token, $this->cacheWriterTimeout));
        } finally {
            $this->withRetries(fn () => $this->purgeCachedDefinition($definitionKey));
        }
    }

    /**
     * Run a cache operation under the document's tenant when tenant-per-document is enabled.
     *
     * @param  callable(): mixed  $callback
     */
    private function withDocumentTenant(Document $document, callable $callback): void
    {
        $tenant = $document->getTenant();

        // A tenant of null is not a tenant to switch to. Collection definitions
        // are the one kind of row createDocument() lets through without one
        // under tenant-per-document, and readers still resolve their cache key
        // under the adapter's tenant, so borrowing the document's null here
        // purged an epoch no reader ever looks at and left every cached
        // _metadata entry - a negative marker above all - live for its full TTL.
        if ($this->hasSharedTables() && $this->isTenantPerDocument() && $tenant !== null) {
            $this->withTenant($tenant, $callback);

            return;
        }

        $callback();
    }

    private function getDocumentIdentity(Document $document): string
    {
        if (! $this->adapter->isTenantPerDocument()) {
            return $document->getId();
        }

        return ($document->getTenant() ?? '').'\0'.$document->getId();
    }

    /**
     * Cleans a specific document from cache and triggers Event::DocumentPurge, whose
     * lifecycle hook exceptions reach the caller.
     *
     * Note: Do not retry this method as it triggers events. Use purgeCachedDocumentInternal() with retry instead.
     *
     * @throws Exception
     */
    public function purgeCachedDocument(string $collection, string $id): void
    {
        $this->purgeCachedDocumentInternal($collection, $id);

        $this->invalidate(Event::DocumentPurge, new Document([
            Document::ID => $id,
            Document::COLLECTION => $collection,
        ]));

        $listeners = $this->listens(Event::DocumentPurge);
        if ($listeners !== []) {
            $this->dispatchPropagating(new Event\Document\Purged($collection, $id), $listeners);
        }
    }

    /**
     * Announce the purge of a written document once the outermost transaction of its
     * invalidation scope has committed, under the tenant and the hook silences in force
     * when it was written. A write the adapter holds no transaction for is already
     * durable and announces at once.
     */
    private function queueDocumentPurge(string $collectionId, string $id): void
    {
        $listeners = $this->listens(Event::DocumentPurge);
        if ($listeners === []) {
            return;
        }

        $purged = new Event\Document\Purged($collectionId, $id);

        if (! $this->adapter->inTransaction()) {
            $this->dispatchPropagating($purged, $listeners);

            return;
        }

        $context = $this->getEventContext();
        $tenant = $this->getTenant();
        $silenced = \array_keys($this->silencedListeners()->get());
        $announce = fn () => $this->dispatchPropagating($purged, $this->listens(Event::DocumentPurge));

        $this->afterCommit[$context][] = function (bool $confirmed) use ($tenant, $silenced, $announce): void {
            $this->withTenant(
                $tenant,
                $silenced === [] ? $announce : fn () => $this->silent($announce, $silenced),
            );
        };
    }

    /**
     * @param  array<Document>  $documents
     */
    private function queueDocumentPurges(string $collectionId, array $documents): void
    {
        foreach ($documents as $document) {
            $this->withDocumentTenant(
                $document,
                fn () => $this->queueDocumentPurge($collectionId, $document->getId())
            );
        }
    }

    /**
     * Purge every cached query result of a collection namespace: the find() query
     * cache and the caller-owned withCache() region.
     */
    public function purgeCachedQueries(string $collection, ?string $namespace = null): bool
    {
        $collection = $this->silent(fn () => $this->findCollection($collection))?->getId() ?? $collection;
        $epochKey = $this->getQueryCacheKey($collection, $namespace).'#epoch';

        try {
            $this->cache->purge($epochKey);
            $rotated = $this->cache->save($epochKey, \bin2hex(\random_bytes(16))) !== false;
        } catch (Exception $error) {
            Console::warning('Warning: Failed to purge the cached queries: '.$error->getMessage());
            $rotated = false;
        }

        try {
            $this->queryCache?->invalidateCollection($this->getQueryCacheScope($namespace), $collection);
        } catch (Exception $error) {
            Console::warning('Warning: Failed to purge the query cache: '.$error->getMessage());

            return false;
        }

        return $rotated;
    }

    /**
     * Execute a callback behind a version-protected cache-aside lookup. Documents of a collection with encrypted
     * attributes, or embedding such documents, are not cached.
     *
     * @template T
     * @param  callable(): T  $callback
     * @return T
     *
     * @throws AuthorizationException
     */
    public function withCache(
        string $key,
        callable $callback,
        ?string $hash = '',
    ): mixed {
        if ($hash === null || $this->adapter->inTransaction() || ! $this->cache->supportsVersioning()) {
            return $callback();
        }

        $epochKey = $key.'#epoch';
        try {
            $epoch = $this->cache->load($epochKey, self::TTL);
            if ($epoch === false || $epoch === null) {
                $epoch = \bin2hex(\random_bytes(16));
                if ($this->cache->save($epochKey, $epoch) === false) {
                    return $callback();
                }
            }
            if (! \is_string($epoch) || $epoch === '') {
                return $callback();
            }
        } catch (Throwable $error) {
            Console::warning('Warning: Failed to load cache epoch: '.$error->getMessage());

            return $callback();
        }

        $physicalKey = $key.'#'.$epoch.':'.$hash;

        $shouldRefreshCache = false;

        try {
            $cached = $this->cache->load($physicalKey, self::TTL);
        } catch (Throwable $error) {
            Console::warning('Warning: Failed to load cache value: '.$error->getMessage());
            $cached = false;
        }

        if ($cached !== false && $cached !== null) {
            $cachedValue = \is_array($cached) && \array_key_exists('value', $cached)
                ? $cached['value']
                : false;

            if ($cachedValue !== false) {
                $decoded = $cachedValue;
                $collectionId = $cached['collection'] ?? null;

                if (\is_string($collectionId) && $collectionId !== '') {
                    $collection = $this->silent(fn () => $this->findCollection($collectionId));

                    if ($collection === null) {
                        $decoded = false;
                    } else {
                        $documentSecurity = $collection->getAttribute('documentSecurity', false);
                        $skipAuth = $this->authorization->isValid(new Input(PermissionType::Read, $collection->getPermissionsByType(PermissionType::Read)));

                        if (! $skipAuth && ! $documentSecurity && $collection->getId() !== self::METADATA) {
                            throw new AuthorizationException($this->authorization->getDescription());
                        }

                        $type = $cached['type'] ?? null;
                        $payload = $type === 'document' ? [$cachedValue] : $cachedValue;

                        if (! \is_array($payload)) {
                            $decoded = false;
                        } else {
                            $documents = [];
                            $forms = $this->cacheForms();

                            foreach ($payload as $item) {
                                if (! \is_array($item)) {
                                    $decoded = false;
                                    break;
                                }

                                // Saved by a version that caches encrypted values decoded.
                                if ($forms->isEncrypted($item)) {
                                    $decoded = false;
                                    break;
                                }

                                /** @var array<string, mixed> $item */
                                $document = $this->newDocument($collection->getId(), $item);
                                $document = $this->casting($collection, $document);

                                if ($this->isTtlExpired($collection, $document)) {
                                    $decoded = false;
                                    break;
                                }

                                if (! $skipAuth && $documentSecurity && $collection->getId() !== self::METADATA) {
                                    if (! $this->authorization->isValid(new Input(PermissionType::Read, $document->getPermissionsByType(PermissionType::Read)))) {
                                        if ($type === 'document') {
                                            $decoded = false;
                                            break;
                                        }

                                        continue;
                                    }
                                }

                                $documents[] = $document;
                            }

                            if ($decoded !== false) {
                                $decoded = $type === 'document' ? ($documents[0] ?? false) : $documents;
                            }
                        }
                    }
                }

                if ($decoded !== false) {
                    return $decoded;
                }
            }

            $shouldRefreshCache = true;
        }

        if ($shouldRefreshCache) {
            try {
                $this->cache->purge($physicalKey);
            } catch (Throwable $error) {
                Console::warning('Warning: Failed to purge rejected cache value: '.$error->getMessage());
            }
        }

        try {
            $version = $this->cache->getLease($physicalKey);
        } catch (Throwable $error) {
            Console::warning('Warning: Failed to get cache version: '.$error->getMessage());

            return $callback();
        }

        $callbackValue = $callback();

        if ($callbackValue !== false) {
            try {
                $encoded = $this->encodeCacheValue($callbackValue);

                // Its key is the caller's, so it cannot be told apart from one an older version reads as decoded.
                if ($encoded !== false && ! $this->cacheForms()->isEncrypted($encoded['value'])) {
                    $this->cache->saveWithLease($physicalKey, $encoded, '', $version);
                }
            } catch (Throwable $error) {
                Console::warning('Warning: Failed to save cache value: '.$error->getMessage());
            }
        }

        /** @var T $callbackValue */
        return $callbackValue;
    }

    /**
     * @return array<string, mixed>|false
     */
    private function encodeCacheValue(mixed $value): array|false
    {
        if ($value instanceof Document) {
            $collection = $value->getCollection();

            return $collection === '' ? false : [
                'collection' => $collection,
                'type' => 'document',
                'value' => $value->getArrayCopy(),
            ];
        }

        if (! \is_array($value)) {
            return ['value' => $value];
        }

        $collection = null;
        $documents = [];
        $hasDocuments = false;
        $hasNonDocuments = false;

        foreach ($value as $item) {
            if (! $item instanceof Document) {
                if ($hasDocuments || $this->containsDocument($item)) {
                    return false;
                }

                $hasNonDocuments = true;
                continue;
            }

            if ($hasNonDocuments) {
                return false;
            }

            $documentCollection = $item->getCollection();
            if ($documentCollection === '' || ($collection !== null && $collection !== $documentCollection)) {
                return false;
            }

            $collection = $documentCollection;
            $hasDocuments = true;
            $documents[] = $item->getArrayCopy();
        }

        return $hasDocuments ? [
            'collection' => $collection,
            'type' => 'documents',
            'value' => $documents,
        ] : ['value' => $value];
    }

    private function containsDocument(mixed $value): bool
    {
        if ($value instanceof Document) {
            return true;
        }

        if (! \is_array($value)) {
            return false;
        }

        foreach ($value as $item) {
            if ($this->containsDocument($item)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Find Documents
     *
     * @param  string  $collection  The collection identifier
     * @param  array<Query>  $queries  Queries for filtering, sorting, pagination, and selection; aggregates and groupBy
     *                                 are refused (see aggregate())
     * @param  PermissionType  $forPermission  The permission type to check for authorization
     * @return array<Document>
     *
     * @throws DatabaseException
     * @throws QueryException
     * @throws TimeoutException
     * @throws Exception
     */
    public function find(string $collection, array $queries = [], PermissionType $forPermission = PermissionType::Read): array
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));

        return $this->fetch($definition, $this->rewriteQueries(Event::DocumentFind, $definition, $queries), $forPermission, false);
    }

    /**
     * @param  array<Query>  $queries
     * @param  bool  $aggregate  Whether the queries must aggregate (aggregate()) or must not (find())
     * @param  array<Query>|null  $adapterQueries  Receives the queries as the adapter's find() was handed them, or
     *                                             null when they can match no document and the adapter is not read
     * @param-out array<Query>|null  $adapterQueries
     * @param  array<string, Document>  $joinedByAlias  Receives the collection each join reads, keyed by join alias
     * @param-out array<string, Document>  $joinedByAlias
     * @param  bool  $forUpdate  Whether to lock the rows read until the open transaction ends
     * @return array<Document>
     *
     * @throws DatabaseException
     * @throws QueryException
     * @throws TimeoutException
     * @throws Exception
     */
    private function fetch(Collection $collection, array $queries, PermissionType $forPermission, bool $aggregate, ?array &$adapterQueries = null, array &$joinedByAlias = [], bool $forUpdate = false): array
    {
        $adapterQueries = null;
        $joinedByAlias = [];

        $queryCacheQueries = $queries;

        $this->checkQueryTypes($queries);
        $queries = self::resolveOneToManyJoins($collection, $queries);

        $joinedCollectionsById = null;

        if ($this->validation()->get()) {
            $joinedCollectionsById = $this->resolveJoinedCollections($queries);
            $this->validateDocumentsQueries($collection, $queries, $joinedCollectionsById);
            $this->validateRelationshipSelects($collection, $queries);
        }

        $documentSecurity = $collection->getAttribute('documentSecurity', false);
        $collectionGranted = $this->authorization->isValid(new Input($forPermission, $collection->getPermissionsByType($forPermission)));

        if (! $collectionGranted && ! $documentSecurity && $collection->getId() !== self::METADATA) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        $relationships = self::relationshipAttributes($collection);

        $parsed = Query::groupByType($queries);
        $filters = $parsed->filters;
        $selects = $parsed->selections;
        $joins = $parsed->joins;
        // Skipping authorization would also skip the joined collections' permission filters,
        // so with joins the main collection's grant travels to the adapter instead.
        $skipAuth = $collectionGranted && empty($joins);
        $distinct = $parsed->distinct;
        $limit = $parsed->limit;
        $offset = $parsed->offset;
        $orderAttributes = $parsed->orderAttributes;
        $orderTypes = $parsed->orderTypes;
        $cursor = $parsed->cursor;
        $cursorDirection = $parsed->cursorDirection ?? CursorDirection::After;

        $isAggregation = $parsed->isAggregation();

        if ($isAggregation !== $aggregate) {
            throw new QueryException($aggregate
                ? 'aggregate() needs an aggregate or groupBy query'
                : 'find() does not run aggregate or groupBy queries: use aggregate()');
        }

        $this->assertReadable($parsed);

        $joinedCollectionsById ??= $this->resolveJoinedCollections($joins);
        $joinDocumentSecurity = [];
        if (! empty($joins)) {
            $joinDocumentSecurity = $this->authorizeJoins($joins, $forPermission, $joinedCollectionsById);
        }

        $joinedByAlias = $this->joinedCollectionsByAlias($joins, $joinedCollectionsById);
        $joinedCollections = $isAggregation ? [] : $joinedByAlias;

        // 7.x read a random order with a cursor as a random order without one, so the cursor is dropped as it was.
        if (\in_array(OrderDirection::Random, $orderTypes, true)) {
            $cursor = null;
        }

        if ($joinedCollections !== [] && $cursor !== null) {
            [$orderAttributes, $cursor] = $this->qualifyJoinedOrders($collection, $orderAttributes, $cursor, $joinedCollections);
        }

        if (! $isAggregation && ! $distinct) {
            [$orderAttributes, $orderTypes] = $this->addTieBreaks($collection, $orderAttributes, $orderTypes, $filters, $joins, $joinedCollections, ! empty($cursor), $selects);
        }

        if (! empty($cursor)) {
            if ($isAggregation) {
                throw new QueryException('Cursor pagination is not supported with aggregation queries');
            }

            $this->assertCursorOrdersAreComparable($collection, $orderAttributes, $joinedCollections);

            if ($joins === [] && ! $distinct && $this->validation()->get() && $cursor->getId() === '') {
                throw new QueryException('Invalid query: Invalid cursor: '.(new UID($this->adapter->limits()->uidLength))->getDescription());
            }

            if ($distinct) {
                $this->assertDistinctCursorOrder($selects, $orderAttributes);
            }

            if ($joins !== [] || $distinct) {
                $this->assertCursorHasOrderValues($cursor, $orderAttributes);
            }

            if ($joins === []) {
                foreach ($orderAttributes as $order) {
                    if ($cursor->getAttribute($order) === null) {
                        throw new OrderException(
                            message: "Order attribute '{$order}' is empty",
                            attribute: $order
                        );
                    }
                }
            }
        }

        if (! empty($cursor) && $cursor->getCollection() !== $collection->getId()) {
            throw new DatabaseException('cursor Document must be from the same Collection.');
        }

        if (! empty($cursor)) {
            $cursor = $this->encode($collection, clone $cursor);
            $cursor = $this->castBefore($collection, $cursor);
            $cursor = $this->encodeJoins($cursor, $joinedCollections);
            $cursor = $cursor->getArrayCopy();
        } else {
            $cursor = [];
        }

        $outerJoinIds = $distinct ? [] : $this->outerJoinIdSelections($selects, $joins, $joinedCollections);

        $queries = $this->readQueries($collection, $parsed, $joinedByAlias, $outerJoinIds);

        $selections = $this->validateSelections($collection, $selects, $distinct);

        if ($isAggregation) {
            $nestedSelections = [];
        } else {
            $nestedSelections = $this->relationshipHook?->processQueries($relationships, [...$queries, ...$parsed->relationships]) ?? [];
        }

        // Convert relationship filter queries to SQL-level subqueries
        if (! $isAggregation) {
            $convertedQueries = $this->relationshipHook !== null
                ? $this->relationshipHook->convertQueries($relationships, $queries, $collection)
                : $queries;
        } else {
            $convertedQueries = $queries;
        }

        // If conversion returns null, it means no documents can match (relationship filter found no matches)
        if ($convertedQueries === null) {
            $results = [];
        } else {
            $queries = $convertedQueries;
            $adapterQueries = $queries;

            $cacheEntry = null;
            $cacheVersion = '';
            if (
                $this->queryCache !== null
                && $collection->getId() !== self::METADATA
                && $this->adapter->supports(Capability::Caching)
                && ! $this->adapter->inTransaction()
                && ! $forUpdate
                && empty($joins)
            ) {
                $cacheContext = $skipAuth
                    ? $this->authorization->skip(fn () => $this->getQueryCacheField($collection, $queryCacheQueries, forPermission: $forPermission))
                    : $this->getQueryCacheField($collection, $queryCacheQueries, forPermission: $forPermission);

                if ($cacheContext !== null) {
                    $cacheQueries = [
                        'input' => \array_map(
                            fn (Query $query): array => $this->serializeQueryCacheQuery($query),
                            $queryCacheQueries,
                        ),
                        'queries' => \array_map(
                            fn (Query $query): array => $this->serializeQueryCacheQuery($query),
                            $queries,
                        ),
                        'limit' => $limit ?? 25,
                        'offset' => $offset ?? 0,
                        'orderAttributes' => $orderAttributes,
                        'orderTypes' => \array_map(
                            static fn (\Utopia\Query\OrderDirection $direction): string => $direction->value,
                            $orderTypes,
                        ),
                        'cursor' => $this->normalizeQueryCacheQueryValue($cursor),
                        'cursorDirection' => $cursorDirection->value,
                    ];

                    try {
                        $cacheEntry = $this->queryCache->getEntry(
                            $this->getQueryCacheScope(),
                            $collection->getId(),
                            $cacheQueries,
                            $cacheContext,
                        );

                        if ($cacheEntry !== null) {
                            $cached = $this->queryCache->get($cacheEntry);
                            if ($cached !== null) {
                                $results = $cached;
                                $cacheEntry = null;
                            } else {
                                $cacheVersion = $this->queryCache->getLease($cacheEntry);
                            }
                        }
                    } catch (Exception $error) {
                        Console::warning('Warning: Failed to get query results from cache: '.$error->getMessage());
                        $cacheEntry = null;
                    }
                }
            }

            if (! isset($results)) {
                $adapterCollection = $this->readCollection($collection, $joins, $joinedCollectionsById, $joinDocumentSecurity, $collectionGranted);

                $find = fn (): array => $this->adapter->find(
                    $adapterCollection,
                    $queries,
                    $limit ?? 25,
                    $offset ?? 0,
                    $orderAttributes,
                    $orderTypes,
                    $cursor,
                    $cursorDirection,
                    $forPermission,
                    $forUpdate
                );
                $results = $skipAuth ? $this->authorization->skip($find) : $find();

                if ($cacheEntry !== null && $this->queryCache !== null) {
                    try {
                        if (! $this->isReadFromReplica()) {
                            $this->queryCache->set($cacheEntry, $results, $cacheVersion);
                        }
                    } catch (Exception $error) {
                        Console::warning('Failed to save query results to cache: '.$error->getMessage());
                    }
                }
            }
        }

        if ($isAggregation) {
            return $results;
        }

        $hook = $this->relationshipHook;
        if ($hook !== null && ! $hook->isInBatchPopulation() && $hook->isEnabled() && ! empty($relationships) && (empty($selects) || ! empty($nestedSelections))) {
            if (count($results) > 0) {
                $results = $this->silent(fn () => $hook->populateDocuments($results, $collection, $hook->getFetchDepth(), $nestedSelections, ! empty($selects)));
            }
        }

        $collectionId = $collection->getId();
        $hasCustomType = isset($this->documentTypes[$collectionId]);

        foreach ($this->castAfter($collection, $results) as $index => $node) {
            $node = $this->casting($collection, $node);
            if (! $node->isEmpty()) {
                $node->setAttribute(Document::COLLECTION, $collectionId);
            }
            $node = $this->decode($collection, $node, $selections);
            if ($joinedCollections !== []) {
                $node = $this->decodeJoins($node, $joinedCollections);
                foreach ($outerJoinIds as $outerJoinId) {
                    $node->removeAttribute($outerJoinId);
                }
            }

            if ($hasCustomType) {
                $node = $this->convertDocument($collectionId, $node);
            }

            if (! $node->isEmpty()) {
                // Re-appended so $collection stays the last key, where find() has always returned it.
                $node->removeAttribute(Document::COLLECTION);
                $node->setAttribute(Document::COLLECTION, $collectionId);
            }

            $results[$index] = $node;
        }

        $results = $this->decorateDocuments(Event::DocumentFind, $collection, $results);

        if ($collection->getId() === self::METADATA) {
            foreach ($results as $index => $node) {
                $results[$index] = $this->toCollection($node);
            }
        }

        $listeners = $this->listens(Event::DocumentFind);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Found($collection->getId(), \array_values($results)), $listeners);
        }

        return $results;
    }

    /**
     * Find a single document matching the given queries.
     *
     * @param  string  $collection  The collection identifier
     * @param  array<Query>  $queries  Queries for filtering
     * @return Document The matching document, or an empty Document if none found, which fires no event
     *
     * @throws DatabaseException
     */
    public function findOne(string $collection, array $queries = []): Document
    {
        $results = $this->silent(fn () => $this->find($collection, \array_merge([
            Query::limit(1),
        ], $queries)));

        $found = \reset($results);

        if ($found === false) {
            return new Document();
        }

        $listeners = $this->listens(Event::DocumentFind);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Found($found->getCollection(), [$found]), $listeners);
        }

        return $found;
    }

    /**
     * Count Documents
     *
     * Count the number of documents matching the given queries, or with aggregates, groupBy, having or distinct, the
     * number of rows aggregate() or find() returns for them before ordering and paging.
     *
     * @param  string  $collection  The collection identifier
     * @param  array<Query>  $queries  Queries for filtering, joining, aggregating, grouping and distinct; order, limit,
     *                                 offset and cursor queries are ignored
     * @param  int|null  $max  The most documents or rows to count, greater than 0, or null for every match
     * @return int The document or row count
     *
     * @throws DatabaseException
     * @throws QueryException When $max is not greater than 0, or the adapter cannot read the queries
     */
    public function count(string $collection, array $queries = [], ?int $max = null): int
    {
        $this->assertMax($max);

        $collection = $this->silent(fn () => $this->getCollection($collection));
        $queries = $this->rewriteQueries(Event::DocumentCount, $collection, $queries);

        $this->checkQueryTypes($queries);
        $queries = self::resolveOneToManyJoins($collection, $queries);

        $joinedCollections = null;

        if ($this->validation()->get() && $queries !== []) {
            $joinedCollections = $this->resolveJoinedCollections($queries);
            $this->validateDocumentsQueries($collection, $queries, $joinedCollections);
        }

        $documentSecurity = $collection->getAttribute('documentSecurity', false);
        $collectionGranted = $this->authorization->isValid(new Input(PermissionType::Read, $collection->getPermissionsByType(PermissionType::Read)));

        if (! $collectionGranted && ! $documentSecurity && $collection->getId() !== self::METADATA) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        $parsed = Query::groupByType($queries);
        if (self::shapesRows($parsed)) {
            if ($this->validation()->get()) {
                $this->validateRelationshipSelects($collection, $queries);
            }

            $count = $this->readRows(
                $collection,
                Query::groupByType(self::aliasAggregates($queries)),
                $collectionGranted,
                $joinedCollections,
                fn (Document $adapterCollection, array $adapterQueries): int => $this->adapter->count($adapterCollection, $adapterQueries, $max),
                0,
            );
        } else {
            $count = $this->countDocuments($collection, $queries, $collectionGranted, $joinedCollections, $max);
        }

        $listeners = $this->listens(Event::DocumentCount);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Counted($collection->getId(), $count), $listeners);
        }

        return $count;
    }

    /**
     * @param  array<Query>  $queries
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     *
     * @throws DatabaseException
     * @throws QueryException
     */
    private function countDocuments(Collection $collection, array $queries, bool $collectionGranted, ?array $joinedCollections, ?int $max): int
    {
        $prepared = $this->prepareFilterJoinQueries($collection, $queries, self::relationshipAttributes($collection), $collectionGranted, $joinedCollections);
        if ($prepared === null) {
            return 0;
        }

        [$adapterCollection, $adapterQueries, $skipAuth] = $prepared;

        $count = fn (): int => $this->adapter->count($adapterCollection, $adapterQueries, $max);

        return $skipAuth ? $this->authorization->skip($count) : $count();
    }

    /**
     * @param  array<Query>  $queries
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     *
     * @throws DatabaseException
     * @throws QueryException
     */
    private function sumDocuments(Collection $collection, string $attribute, array $queries, bool $collectionGranted, ?array $joinedCollections, ?int $max): int|float
    {
        $prepared = $this->prepareFilterJoinQueries($collection, $queries, self::relationshipAttributes($collection), $collectionGranted, $joinedCollections);
        if ($prepared === null) {
            return 0;
        }

        [$adapterCollection, $adapterQueries, $skipAuth] = $prepared;

        $sum = fn (): int|float => $this->adapter->sum($adapterCollection, $attribute, $adapterQueries, $max);

        return $skipAuth ? $this->authorization->skip($sum) : $sum();
    }

    /**
     * Reads the rows of the statement aggregate() or find() reads for the queries, built and authorized as they
     * build and authorize it, without its order and page.
     *
     * @template T of int|float
     *
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     * @param  Closure(Document, array<Query>): T  $read  Reads the rows of the adapter's collection and queries
     * @param  T  $none  What the read gives when no row can match
     * @return T
     *
     * @throws DatabaseException
     * @throws QueryException
     */
    private function readRows(Collection $collection, ParsedQuery $parsed, bool $collectionGranted, ?array $joinedCollections, Closure $read, int|float $none): int|float
    {
        $this->assertReadable($parsed);

        $joins = $parsed->joins;
        $joinedCollections ??= $this->resolveJoinedCollections($joins);
        $joinDocumentSecurity = $joins === [] ? [] : $this->authorizeJoins($joins, PermissionType::Read, $joinedCollections);

        $queries = $this->readQueries($collection, $parsed, $this->joinedCollectionsByAlias($joins, $joinedCollections), []);

        if (! $parsed->isAggregation() && $this->relationshipHook !== null) {
            $queries = $this->relationshipHook->convertQueries(self::relationshipAttributes($collection), $queries, $collection);
            if ($queries === null) {
                return $none;
            }
        }

        $adapterCollection = $this->readCollection($collection, $joins, $joinedCollections, $joinDocumentSecurity, $collectionGranted);

        $rows = fn (): int|float => $read($adapterCollection, $queries);

        return $collectionGranted && $joins === [] ? $this->authorization->skip($rows) : $rows();
    }

    /**
     * Whether the queries read rows other than one per matching document: groups, aggregates or distinct values.
     */
    private static function shapesRows(ParsedQuery $parsed): bool
    {
        return $parsed->isAggregation() || $parsed->distinct;
    }

    /**
     * @throws QueryException When the adapter cannot read the aggregates, distinct or joins the queries hold
     */
    private function assertReadable(ParsedQuery $parsed): void
    {
        if ($parsed->isAggregation() && ! $this->adapter->supports(Capability::Aggregations)) {
            throw new QueryException('Aggregation queries are not supported by this adapter');
        }

        if ($parsed->distinct && ! $this->adapter->supports(Capability::Aggregations)) {
            throw new QueryException('Distinct queries are not supported by this adapter');
        }

        if ($parsed->joins !== [] && ! $this->adapter->supports(Capability::Joins)) {
            throw new QueryException('Join queries are not supported by this adapter');
        }

        $this->assertJoinCount($parsed->joins);
    }

    /**
     * The queries the adapter reads for aggregate() and find(), and for count() and sum() over the same rows.
     *
     * @param  array<string, Document>  $joinedByAlias  The collection each join alias reads
     * @param  list<string>  $outerJoinIds  The joined ids selected to tell an unmatched outer row (see outerJoinIdSelections())
     * @return array<Query>
     *
     * @throws QueryException When a distinct read selects an encrypted attribute
     */
    private function readQueries(Collection $collection, ParsedQuery $parsed, array $joinedByAlias, array $outerJoinIds): array
    {
        if ($parsed->distinct) {
            self::assertNoEncryptedSelection($collection, $parsed->selections, $joinedByAlias);
        }

        $queries = \array_merge(
            $parsed->selections,
            $outerJoinIds === [] ? [] : [Query::select($outerJoinIds)],
            $this->convertQueries($collection, \array_merge($parsed->filters, $parsed->aggregations, $parsed->having, $parsed->joins), $joinedByAlias),
        );

        if ($parsed->groupBy !== []) {
            $queries[] = Query::groupBy($parsed->groupBy);
        }

        if ($parsed->distinct) {
            $queries[] = Query::distinct();
        }

        return $queries;
    }

    /**
     * A distinct read compares stored values, and equal values of an encrypted attribute are stored apart, so it
     * cannot select one, of the collection read or of a join. `*` selects the `$id` too, which tells every row apart, so
     * it is accepted.
     *
     * @param  array<Query>  $selects
     * @param  array<string, Document>  $joinedByAlias  The collection each join alias reads
     *
     * @throws QueryException
     */
    private static function assertNoEncryptedSelection(Collection $collection, array $selects, array $joinedByAlias): void
    {
        $encrypted = [];
        foreach (['' => $collection] + $joinedByAlias as $alias => $definition) {
            foreach (Collection::fromDocument($definition)->attributes() as $attribute) {
                if (\in_array('encrypt', $attribute->filters, true)) {
                    $encrypted[$alias === '' ? $attribute->key : $alias.'.'.$attribute->key] = true;
                }
            }
        }

        foreach ($selects as $select) {
            foreach ($select->getValues() as $attribute) {
                if (\is_string($attribute) && isset($encrypted[$attribute])) {
                    throw new QueryException('Cannot select distinct encrypted attribute: '.$attribute);
                }
            }
        }
    }

    /**
     * The collection handed to the adapter for a read, carrying what it needs to authorize and qualify each join.
     *
     * @param  array<Query>  $joins
     * @param  array<string, Document>  $joinedCollections  The collection each join names, by its id
     * @param  array<string, bool>  $joinDocumentSecurity
     */
    private function readCollection(Collection $collection, array $joins, array $joinedCollections, array $joinDocumentSecurity, bool $collectionGranted): Document
    {
        return $this->withJoinIndexed(
            $this->withJoinAttributes($this->withJoinAuthorization($collection, $joinDocumentSecurity, $collectionGranted), $joins, $joinedCollections),
            $joins,
            $joinedCollections,
        );
    }

    /**
     * Sum an attribute
     *
     * Sum an attribute for all matching documents, or with groupBy or distinct, over the rows aggregate() or find()
     * returns for them before ordering and paging, where the attribute is one of their groups or selections.
     *
     * @param  string  $collection  The collection identifier
     * @param  string  $attribute  The attribute to sum
     * @param  array<Query>  $queries  Queries for filtering, joining, grouping and distinct; order, limit, offset and
     *                                 cursor queries are ignored
     * @param  int|null  $max  The most documents or rows to include in the sum, greater than 0, or null for every match
     * @return float|int The sum of the attribute values
     *
     * @throws DatabaseException
     * @throws LimitException When the sum overflows the range of a double, or an integer sum the range of a 64-bit
     *                         integer
     * @throws QueryException When $max is not greater than 0, the adapter cannot read the queries, or the attribute is
     *                        not a column of the grouped or distinct rows
     */
    public function sum(string $collection, string $attribute, array $queries = [], ?int $max = null): float|int
    {
        $this->assertMax($max);

        $collection = $this->silent(fn () => $this->getCollection($collection));
        $queries = $this->rewriteQueries(Event::DocumentSum, $collection, $queries);

        $this->checkQueryTypes($queries);
        $queries = self::resolveOneToManyJoins($collection, $queries);

        $joinedCollections = null;

        if ($this->validation()->get()) {
            $joinedCollections = $this->resolveJoinedCollections($queries);
            if ($queries !== []) {
                $this->validateDocumentsQueries($collection, $queries, $joinedCollections);
            }
            $this->validateSumAttribute($collection, $attribute, $queries, $joinedCollections);
        }

        if (! \str_contains($attribute, '.') && ! $this->declaresSumAttribute($collection, $attribute)) {
            $joinedCollections ??= $this->resolveJoinedCollections($queries);
            $attribute = $this->resolveSumAttribute($collection, $attribute, $queries, $joinedCollections);
        }

        $documentSecurity = $collection->getAttribute('documentSecurity', false);
        $collectionGranted = $this->authorization->isValid(new Input(PermissionType::Read, $collection->getPermissionsByType(PermissionType::Read)));

        if (! $collectionGranted && ! $documentSecurity && $collection->getId() !== self::METADATA) {
            throw new AuthorizationException($this->authorization->getDescription());
        }

        $parsed = Query::groupByType($queries);
        if (self::shapesRows($parsed)) {
            if ($this->validation()->get()) {
                $this->validateRelationshipSelects($collection, $queries);
            }

            $sum = $this->readRows(
                $collection,
                Query::groupByType(self::aliasAggregates($queries)),
                $collectionGranted,
                $joinedCollections,
                fn (Document $adapterCollection, array $adapterQueries): int|float => $this->adapter->sum($adapterCollection, $attribute, $adapterQueries, $max),
                0,
            );
        } else {
            $sum = $this->sumDocuments($collection, $attribute, $queries, $collectionGranted, $joinedCollections, $max);
        }

        self::assertFinite($sum);

        $listeners = $this->listens(Event::DocumentSum);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Summed($collection->getId(), $attribute, $sum), $listeners);
        }

        return $sum;
    }

    /**
     * A batch size above BATCH_SIZE is refused; one below 1 reads and writes one document at a time.
     *
     * @return int<1, max>
     *
     * @throws LimitException
     */
    private static function batchSize(int $batchSize): int
    {
        if ($batchSize > self::BATCH_SIZE) {
            throw new LimitException('Batch size must be at most '.self::BATCH_SIZE.', got '.$batchSize);
        }

        return \max(1, $batchSize);
    }

    /**
     * @throws QueryException
     */
    private function assertMax(?int $max): void
    {
        if ($max !== null && $max <= 0) {
            throw new QueryException('Max must be greater than 0');
        }
    }

    /**
     * A bare name the main collection does not declare reads the attribute of the one aliased join whose
     * collection declares it, as an aggregate in find() does. Any other name is returned as given, for the
     * validator to accept or refuse.
     *
     * @param  array<Query>  $queries
     * @param  array<string, Document>  $joinedCollections  The collection each join names, by its id
     *
     * @throws QueryException
     */
    private function resolveSumAttribute(Document $collection, string $attribute, array $queries, array $joinedCollections): string
    {
        try {
            return $this->qualifyJoinedAttribute($collection, $attribute, $this->aliasedJoinCollections($queries, $joinedCollections));
        } catch (QueryException $exception) {
            throw new QueryException('Invalid query: '.$exception->getMessage(), previous: $exception);
        }
    }

    /**
     * The collection each join reads, by its alias.
     *
     * @param  array<Query>  $queries
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     * @return array<string, Document>
     */
    private function aliasedJoinCollections(array $queries, ?array $joinedCollections = null): array
    {
        $joins = \array_values(\array_filter(
            $queries,
            static fn (Query $query): bool => $query->getMethod()->isJoin(),
        ));

        return $this->joinedCollectionsByAlias($joins, $joinedCollections);
    }

    /**
     * `alias.name` for a bare name the main collection does not declare and exactly one of the joined collections
     * declares as a non-relationship attribute; any other name as given.
     *
     * @param  array<string, Document>  $joinedCollections  The collection each join reads, by its alias
     *
     * @throws QueryException  when several joined collections declare the name
     */
    private function qualifyJoinedAttribute(Document $collection, string $attribute, array $joinedCollections): string
    {
        if (\str_contains($attribute, '.') || $this->declaresSumAttribute($collection, $attribute)) {
            return $attribute;
        }

        $aliases = [];
        foreach ($joinedCollections as $alias => $joined) {
            foreach (Collection::fromDocument($joined)->attributes() as $declared) {
                if ($declared->key === $attribute && $declared->relationship === null) {
                    $aliases[] = $alias;
                    break;
                }
            }
        }

        if (\count($aliases) > 1) {
            throw new QueryException('Attribute "'.$attribute.'" is ambiguous across joins; qualify it with a join alias');
        }

        return $aliases === [] ? $attribute : $aliases[0].'.'.$attribute;
    }

    private function declaresSumAttribute(Document $collection, string $attribute): bool
    {
        foreach ([...self::internalAttributesFor(true), ...Collection::fromDocument($collection)->attributes()] as $declared) {
            if ($declared->key === $attribute) {
                return true;
            }
        }

        return false;
    }

    /**
     * sum() adds up what a sum aggregate adds up: a numeric attribute that is not an array or encrypted, of the
     * main collection or, under a join alias, of the collection that join reads.
     *
     * @param  array<Query>  $queries
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     *
     * @throws QueryException
     */
    private function validateSumAttribute(Document $collection, string $attribute, array $queries, ?array $joinedCollections = null): void
    {
        $attributes = Collection::fromDocument($collection)->attributes();

        foreach ($attributes as $declared) {
            if ($declared->key === $attribute) {
                if (! $declared->array && $declared->isNumeric() && ! \in_array('encrypt', $declared->filters, true)) {
                    return;
                }
                break;
            }
        }

        $supportForAttributes = $this->adapter->supports(Capability::DefinedAttributes);

        if (! \str_contains($attribute, '.') && $this->declaresSumAttribute($collection, $attribute)) {
            $validator = $this->getSumValidator($collection, $attributes, $supportForAttributes);
        } else {
            $validator = new Aggregate($attributes, $supportForAttributes, $this->adapter->hasSharedTables());
            $joins = [];
            foreach ($this->aliasedJoinCollections($queries, $joinedCollections) as $alias => $joined) {
                $joins[] = JoinedCollection::of($alias, $joined);
            }
            $validator->allowJoins($joins);
        }

        if (! $validator->isValid(Query::sum($attribute))) {
            throw new QueryException('Invalid query: '.$validator->getDescription());
        }
    }

    /**
     * The aggregate validator of a sum of an attribute the collection declares, built once per
     * collection schema like the documents validators. It is never handed joins, so no state of
     * one sum reaches the next.
     *
     * @param  list<Attribute>  $attributes
     */
    private function getSumValidator(Document $collection, array $attributes, bool $supportForAttributes): Aggregate
    {
        $key = $this->getCollectionMetadataCacheKey($collection->getId())
            .'::'.(int) $supportForAttributes.(int) $this->adapter->hasSharedTables()
            .'::'.Collection::fromDocument($collection)->fingerprint();

        if (isset($this->sumValidatorCache[$key])) {
            return $this->sumValidatorCache[$key];
        }

        if (\count($this->sumValidatorCache) >= self::DOCUMENTS_VALIDATOR_CACHE_LIMIT) {
            $this->sumValidatorCache = [];
        }

        return $this->sumValidatorCache[$key] = new Aggregate($attributes, $supportForAttributes, $this->adapter->hasSharedTables());
    }

    /**
     * Yield each document matching the queries, read in batches of $batchSize. A limit in the queries caps the
     * iteration, and an offset or a cursorAfter in them positions the first batch only.
     *
     * With a {@see Queries} hook registered, the collection is resolved and the queries rewritten when this is
     * called, so a missing collection or a refusal throws then; without one, they throw when the generator is iterated.
     *
     * @param  array<Query>  $queries
     * @return Generator<int, Document>
     *
     * @throws DatabaseException When the queries hold a cursorBefore
     * @throws LimitException When $batchSize is above BATCH_SIZE
     * @throws NotFoundException When a {@see Queries} hook is registered and the collection does not exist
     */
    public function cursor(
        string $collection,
        array $queries = [],
        int $batchSize = self::CURSOR_BATCH_SIZE,
        PermissionType $forPermission = PermissionType::Read,
    ): Generator {
        $batchSize = self::batchSize($batchSize);

        if ($this->queryHooks !== []) {
            $queries = $this->rewriteQueries(Event::DocumentFind, $this->silent(fn () => $this->getCollection($collection)), $queries);
        }

        $parsed = Query::groupByType($queries);

        if ($parsed->cursor !== null && $parsed->cursorDirection === CursorDirection::Before) {
            throw new DatabaseException('Cursor '.CursorDirection::Before->value.' not supported in this method.');
        }

        $filters = \array_values(\array_filter(
            $queries,
            static fn (Query $query): bool => ! \in_array($query->getMethod(), [Method::Limit, Method::Offset, Method::CursorAfter, Method::CursorBefore], true),
        ));

        return $this->pages($collection, $filters, $batchSize, $forPermission, $parsed->limit, $parsed->offset, $parsed->cursor);
    }

    /**
     * @param  array<Query>  $queries  The queries without their limit, offset and cursor
     * @return Generator<int, Document>
     *
     * @throws DatabaseException
     */
    private function pages(
        string $collection,
        array $queries,
        int $batchSize,
        PermissionType $forPermission,
        ?int $remaining,
        ?int $offset,
        ?Document $cursor,
    ): Generator {
        $check = null;

        while ($remaining === null || $remaining > 0) {
            $size = $remaining === null ? $batchSize : \min($batchSize, $remaining);
            $page = [Query::limit($size)];
            if ($offset !== null) {
                $page[] = Query::offset($offset);
            }
            if ($cursor !== null) {
                $page[] = Query::cursorAfter($cursor);
            }

            $documents = $this->find($collection, [...$page, ...$queries], $forPermission);
            $last = \end($documents);
            $pages = $last !== false && \count($documents) === $size && ($remaining === null || $remaining > $size);

            if ($pages) {
                $check ??= $this->nextPageCheck($collection, $queries);
                $check($last);
            }

            foreach ($documents as $document) {
                yield $document;
            }

            if (! $pages) {
                return;
            }

            if ($remaining !== null) {
                $remaining -= \count($documents);
            }
            $offset = null;
            $cursor = $last;
        }
    }

    /**
     * Run aggregation queries (count, sum, avg, min, max, groupBy) and return one row per group. An aggregate without
     * an alias comes back under `<method>_<attribute>`, or `<method>` for count('*').
     *
     * Counts and bitwise aggregates are integers, a bitwise one the signed 64-bit result on every engine, averages,
     * deviations and variances floats, and a sum an integer over an integer attribute and a float otherwise; min() and
     * max() are typed as their attribute. Each group is named as
     * a read names its attribute, a joined one qualified by its join alias, and typed and decoded as a read returns it.
     *
     * @param  array<Query>  $queries  At least one aggregate or groupBy query
     * @return list<array<string, mixed>>
     *
     * @throws DatabaseException
     * @throws LimitException When a sum, average, deviation or variance overflows the range of a double, or an integer
     *                         sum the range of a 64-bit integer
     * @throws QueryException When the queries hold no aggregate or groupBy
     */
    public function aggregate(string $collection, array $queries): array
    {
        $definition = $this->silent(fn () => $this->getCollection($collection));
        $queries = self::aliasAggregates($this->rewriteQueries(Event::DocumentAggregate, $definition, $queries));

        $floating = self::floatingAggregates($queries);
        $adapterQueries = null;
        $joinedByAlias = [];
        $results = $this->fetch($definition, $queries, PermissionType::Read, true, $adapterQueries, $joinedByAlias);
        $aggregation = Aggregation::from($this, $definition, $joinedByAlias, $queries);

        $rows = [];
        foreach ($results as $row) {
            $row = $row->getArrayCopy();
            foreach ($floating as $alias) {
                self::assertFinite($row[$alias] ?? null);
            }
            $rows[] = $aggregation->decode($row);
        }

        $listeners = $this->listens(Event::DocumentAggregate);
        if ($listeners !== []) {
            $this->dispatch(new Event\Document\Aggregated($collection, $rows), $listeners);
        }

        return $rows;
    }

    /**
     * @param  array<Query>  $queries  Each aggregate aliased by aliasAggregates()
     * @return list<string>
     */
    private static function floatingAggregates(array $queries): array
    {
        $aliases = [];
        foreach ($queries as $query) {
            if (\in_array($query->getMethod(), self::FLOATING_AGGREGATES, true)) {
                $aliases[] = $query->getAlias();
            }
        }

        return $aliases;
    }

    /**
     * SQLite, MongoDB and the adapters that sum in PHP answer a double that overflowed with infinity, which no caller
     * can tell from a value, so it is refused as MariaDB, MySQL and PostgreSQL refuse it.
     *
     * @throws LimitException
     */
    private static function assertFinite(mixed $value): void
    {
        $finite = match (true) {
            \is_float($value) => \is_finite($value),
            \is_string($value) => \preg_match('/^[+-]?(inf|infinity|nan)$/i', $value) !== 1,
            default => true,
        };

        if (! $finite) {
            throw new LimitException('Value out of range');
        }
    }

    /**
     * @param  array<Query>  $queries
     * @return array<Query>
     *
     * @throws QueryException When two aggregates are given the same alias, or an aggregate's default alias is already
     *                         taken by another aggregate
     */
    private static function aliasAggregates(array $queries): array
    {
        $taken = [];
        foreach ($queries as $query) {
            $alias = $query->getAlias();
            if (! $query->getMethod()->isAggregate() || $alias === '') {
                continue;
            }

            if (isset($taken[$alias])) {
                throw new QueryException('Invalid query: Aggregate alias "'.$alias.'" is given to more than one aggregate');
            }
            $taken[$alias] = true;
        }

        foreach ($queries as $index => $query) {
            $method = $query->getMethod();
            if (! $method->isAggregate() || $query->getAlias() !== '') {
                continue;
            }

            $attribute = $query->getAttribute();
            $alias = Aggregation::alias($query);

            if (isset($taken[$alias])) {
                throw new QueryException("The default aggregate alias '{$alias}' is used by more than one aggregate; give each of them an explicit alias");
            }
            $taken[$alias] = true;

            $queries[$index] = new Query($method, $attribute, $query->getValues(), $alias);
        }

        return $queries;
    }

    /**
     * The direction of the sequence tie break that lets an index serve the whole order.
     *
     * InnoDB ends every secondary index with the primary key in ascending order, so an index whose
     * attributes are exactly the order attributes also orders by sequence: ascending when the order
     * reads the index forward, descending when it reads it backward. `(x)` serves `x DESC, _id DESC`
     * and `(x DESC)` serves `x DESC, _id ASC`; any other pairing filesorts every row in range. With no
     * such index the tie break follows the leading direction, which is what an ascending index wants.
     *
     * The index may also hold attributes that a filter pins to a single value, before, between or after
     * the order attributes: with `status = ?` and `type = ?`, `(status, x DESC, type)` reads in
     * `x DESC, _id ASC` order just like `(x DESC)`.
     *
     * @param  array<string>  $orderAttributes
     * @param  array<OrderDirection>  $orderTypes
     * @param  array<Query>  $filters
     */
    private function tieBreakDirection(Collection $collection, array $orderAttributes, array $orderTypes, array $filters): OrderDirection
    {
        $leading = $orderTypes[0] ?? OrderDirection::Asc;
        if ($orderAttributes === []) {
            return $leading;
        }

        $orderAttributes = \array_values($orderAttributes);
        $orderTypes = \array_values($orderTypes);

        // `= ?` with one value and `IS NULL` each pin a column to a single value, so the index rows that match
        // are ordered by the columns after it. An `and()` group pins like top-level filters; an `or()` pins nothing.
        $pinned = [];
        $pending = \array_values($filters);
        while ($pending !== []) {
            $filter = \array_pop($pending);
            if ($filter->getMethod() === Method::And) {
                foreach ($filter->getValues() as $nested) {
                    if ($nested instanceof Query) {
                        $pending[] = $nested;
                    }
                }
            } elseif ($filter->getMethod() === Method::IsNull
                || ($filter->getMethod() === Method::Equal && \count($filter->getValues()) === 1)) {
                $pinned[$filter->getAttribute()] = true;
            }
        }

        $sizes = [];
        foreach ($collection->attributes() as $attribute) {
            $sizes[$attribute->key] = $attribute->size;
        }

        foreach ($collection->indexes() as $index) {
            if (! \in_array($index->type, [IndexType::Key, IndexType::Unique], true)) {
                continue;
            }

            // Pinned columns may sit before, between or after the order columns: every matching row holds the
            // same value there, so they do not change the order. With them skipped, the index must be exactly
            // the order columns, in order, so the primary key that InnoDB appends comes right after the last.
            $forward = null;
            $matched = 0;
            foreach ($index->attributes as $position => $attribute) {
                if ($matched < \count($orderAttributes) && $attribute === $orderAttributes[$matched]) {
                    $requested = $orderTypes[$matched] ?? OrderDirection::Asc;
                    if (! \in_array($requested, [OrderDirection::Asc, OrderDirection::Desc], true)) {
                        continue 2;
                    }

                    // A prefix-length order column (`name(64)`) holds only the start of each value, so MySQL
                    // cannot read the index in value order. A length that covers the whole column is a full-column
                    // index and still counts. A prefix on a pinned column is fine: every matching row shares it.
                    $length = $index->lengths[$position] ?? 0;
                    $size = $sizes[$attribute] ?? null;
                    if ($length > 0 && ($size === null || $length < $size)) {
                        continue 2;
                    }

                    $same = $requested === ($index->orders[$position] ?? OrderDirection::Asc);
                    if ($forward !== null && $forward !== $same) {
                        continue 2;
                    }
                    $forward = $same;
                    $matched++;

                    continue;
                }

                if (! isset($pinned[$attribute])) {
                    continue 2;
                }
            }

            if ($matched !== \count($orderAttributes)) {
                continue;
            }

            return $forward ? OrderDirection::Asc : OrderDirection::Desc;
        }

        return $leading;
    }

    /**
     * A vector index answers exactly one sort key, the distance: a tie break behind it makes the ordering unanswerable
     * from the index, so tie breaks are only added when a cursor needs a stable page boundary.
     *
     * A joined `$id` behind the main `$sequence` costs MariaDB and MySQL a sort of the whole join instead of reading
     * the main table in index order up to the limit, so it is added only where the rows show the join or a cursor
     * pages them (see showsJoinedRows()).
     *
     * @param  array<string>  $orderAttributes
     * @param  array<OrderDirection>  $orderTypes
     * @param  array<Query>  $filters
     * @param  array<Query>  $joins
     * @param  array<string, Document>  $joinedCollections
     * @param  array<Query>  $selects
     * @return array{array<string>, array<OrderDirection>}
     */
    private function addTieBreaks(Collection $collection, array $orderAttributes, array $orderTypes, array $filters, array $joins, array $joinedCollections, bool $paged, array $selects): array
    {
        $uniqueOrderBy = \in_array(Document::ID, $orderAttributes, true) || \in_array(Document::SEQUENCE, $orderAttributes, true);

        $vectorSearch = false;
        foreach ($filters as $filter) {
            if (\in_array($filter->getMethod(), [Method::VectorCosine, Method::VectorDot, Method::VectorEuclidean], true)) {
                $vectorSearch = true;
                break;
            }
        }

        if ($vectorSearch && ! $paged) {
            return [$orderAttributes, $orderTypes];
        }

        if (! $uniqueOrderBy) {
            $orderTypes[] = $this->tieBreakDirection($collection, $orderAttributes, $orderTypes, $filters);
            $orderAttributes[] = Document::SEQUENCE;
        }

        if ($joins === [] || (! $paged && ! $this->showsJoinedRows($selects, $joinedCollections))) {
            return [$orderAttributes, $orderTypes];
        }

        $aliases = \array_keys($joinedCollections);
        if (\count($aliases) === \count($joins)) {
            foreach (\array_values($joins) as $position => $join) {
                $alias = $aliases[$position];
                $joinedId = $alias.'.'.Document::ID;
                if (
                    ! $this->joinMatchesAtMostOneRow($join, $alias)
                    && ! \in_array($joinedId, $orderAttributes, true)
                    && ! \in_array($alias.'.'.Document::SEQUENCE, $orderAttributes, true)
                ) {
                    $orderAttributes[] = $joinedId;
                    $orderTypes[] = OrderDirection::Asc;
                }
            }
        }

        return [$orderAttributes, $orderTypes];
    }

    /**
     * What find() checks of the cursor it is given for a joined or distinct read, run on a page's last row before the
     * page is yielded, so a read that cannot be paged fails before its caller acts on any row.
     *
     * @param  array<Query>  $queries
     * @return Closure(Document): void
     */
    private function nextPageCheck(string $collection, array $queries): Closure
    {
        $parsed = Query::groupByType($queries);
        if (($parsed->joins === [] && ! $parsed->distinct) || $parsed->isAggregation()) {
            return static function (Document $cursor): void {
            };
        }

        $collection = $this->silent(fn () => $this->getCollection($collection));
        $parsed = Query::groupByType(self::resolveOneToManyJoins($collection, $queries));
        $joins = $parsed->joins;
        $distinct = $parsed->distinct;
        $joinedCollections = $this->joinedCollectionsByAlias($joins, $this->resolveJoinedCollections($joins));
        $selects = $parsed->selections;
        $filters = $parsed->filters;
        $orderAttributes = $parsed->orderAttributes;
        $orderTypes = $parsed->orderTypes;

        return function (Document $cursor) use ($collection, $joins, $distinct, $joinedCollections, $selects, $filters, $orderAttributes, $orderTypes): void {
            $orders = $orderAttributes;
            if ($joinedCollections !== []) {
                [$orders, $cursor] = $this->qualifyJoinedOrders($collection, $orders, $cursor, $joinedCollections);
            }

            if ($distinct) {
                $this->assertDistinctCursorOrder($selects, $orders);
            } else {
                [$orders] = $this->addTieBreaks($collection, $orders, $orderTypes, $filters, $joins, $joinedCollections, true, $selects);
            }

            $this->assertCursorHasOrderValues($cursor, $orders);
        };
    }

    /**
     * Whether a read's rows show anything of its joins. Rows that select only main attributes are equal for every
     * joined row they pair the same main document with, so their order is not observable, and they lack the joined
     * `$id` a cursor over the join has to carry.
     *
     * @param  array<Query>  $selects
     * @param  array<string, Document>  $joinedCollections
     */
    private function showsJoinedRows(array $selects, array $joinedCollections): bool
    {
        if ($selects === []) {
            return true;
        }

        foreach ($selects as $select) {
            foreach ($select->getValues() as $value) {
                if (! \is_string($value)) {
                    continue;
                }
                if ($value === '*') {
                    return true;
                }
                $dot = \strpos($value, '.');
                if ($dot !== false && isset($joinedCollections[\substr($value, 0, $dot)])) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * An inner or left join on the joined `$id` pairs each row it joins onto with at most one joined row, so the rows
     * of the read are told apart without the joined id, and ordering by it would only cost the engine a sort.
     */
    private function joinMatchesAtMostOneRow(Query $join, string $alias): bool
    {
        $on = $join->getJoinOnQueries();
        if (! \in_array($join->getMethod(), [Method::Join, Method::LeftJoin], true) || \count($on) !== 1 || $on[0]->getMethod() !== Method::On) {
            return false;
        }

        [$left, $operator, $right] = \array_pad($on[0]->getValues(), 3, null);
        if ($operator !== '=' || ! \is_string($left) || ! \is_string($right)) {
            return false;
        }

        return ($right === Document::ID || $right === $alias.'.'.Document::ID) && ! \str_starts_with($left, $alias.'.');
    }

    /**
     * A distinct row has no id: only its order values tell it from the next one, so the order has to name every
     * attribute the read selects.
     *
     * @param  array<Query>  $selects
     * @param  array<string>  $orderAttributes
     *
     * @throws QueryException
     */
    private function assertDistinctCursorOrder(array $selects, array $orderAttributes): void
    {
        $selected = [];
        foreach ($selects as $select) {
            foreach ($select->getValues() as $value) {
                if (\is_string($value)) {
                    $selected[] = $value;
                }
            }
        }

        foreach ($selected as $attribute) {
            if (\str_ends_with($attribute, '*')) {
                $selected = [];
                break;
            }
        }

        if ($selected === [] || $orderAttributes === []) {
            throw new QueryException('A cursor on a distinct() read pages along its orders, so the read needs a select() of named attributes and an order on each of them');
        }

        foreach ($selected as $attribute) {
            if (! \in_array($attribute, $orderAttributes, true)) {
                throw new QueryException("A cursor on a distinct() read pages along its orders, so the read must order by every selected attribute, and '{$attribute}' is not ordered");
            }
        }
    }

    /**
     * A cursor on a bare order name only one join declares carries the value under `alias.name`, the
     * name the adapter orders by (SQL::qualifyJoinedOrders()), so the order is qualified here, before
     * the tie keys and the cursor checks read it. A cursor value under the bare name follows it. A
     * name several joins declare is refused rather than read from one of them.
     *
     * @param  array<string>  $orderAttributes
     * @param  array<string, Document>  $joinedCollections
     * @return array{array<string>, Document}
     *
     * @throws QueryException
     */
    private function qualifyJoinedOrders(Document $collection, array $orderAttributes, Document $cursor, array $joinedCollections): array
    {
        foreach ($orderAttributes as $index => $attribute) {
            $qualified = $this->qualifyJoinedAttribute($collection, $attribute, $joinedCollections);
            if ($qualified === $attribute) {
                continue;
            }

            $orderAttributes[$index] = $qualified;
            if ($cursor->offsetExists($attribute) && ! $cursor->offsetExists($qualified)) {
                $cursor = clone $cursor;
                $cursor->setAttribute($qualified, $cursor->getAttribute($attribute));
            }
        }

        return [$orderAttributes, $cursor];
    }

    /**
     * A cursor pages along the values of a read's order, which the engine compares with the cursor's: an array, object,
     * spatial or vector attribute holds no value it can compare, so a read ordered by one cannot be paged by a cursor.
     *
     * @param  array<string>  $orderAttributes
     * @param  array<string, Document>  $joinedCollections  The collection each join reads, by its alias
     *
     * @throws QueryException
     */
    private function assertCursorOrdersAreComparable(Document $collection, array $orderAttributes, array $joinedCollections): void
    {
        foreach ($orderAttributes as $order) {
            $dot = \strpos($order, '.');
            $alias = $dot === false ? null : \substr($order, 0, $dot);
            $owner = $alias === null ? $collection : ($joinedCollections[$alias] ?? null);
            $key = $alias === null ? $order : \substr($order, $dot + 1);

            foreach ($owner === null ? [] : Collection::fromDocument($owner)->attributes() as $attribute) {
                if ($attribute->key === $key && ($attribute->array || \in_array($attribute->type, self::UNCOMPARABLE_TYPES, true))) {
                    throw new QueryException("Cannot page with a cursor along the order of '{$order}': an array, object, spatial or vector attribute has no value a cursor can compare");
                }
            }
        }
    }

    /**
     * A cursor names the row it was read from by the values of the read's order, each under the name the read orders
     * by. A value it lacks is never taken from an attribute of the same name elsewhere in the document.
     *
     * @param  array<string>  $orderAttributes
     *
     * @throws OrderException
     */
    private function assertCursorHasOrderValues(Document $cursor, array $orderAttributes): void
    {
        $values = $cursor->getArrayCopy();
        foreach ($orderAttributes as $order) {
            if (! \array_key_exists($order, $values)) {
                throw new OrderException(
                    message: "Cursor has no value for order attribute '{$order}'. Use a row this read returned as the cursor, and select '{$order}' when the read selects attributes.",
                    attribute: $order,
                );
            }
        }
    }

    /**
     * A relationship query's selects name attributes of the collection it relates to, which the documents validator
     * does not know, so they are checked against that collection.
     *
     * @param  array<Query>  $queries
     *
     * @throws QueryException
     */
    private function validateRelationshipSelects(Collection $collection, array $queries): void
    {
        $relationshipQueries = \array_filter($queries, static fn (Query $query): bool => $query->getMethod() === Method::Relationship);
        if ($relationshipQueries === []) {
            return;
        }

        $relatedCollections = [];
        foreach (self::relationshipAttributes($collection) as $attribute) {
            $relatedCollections[$attribute->key] = $attribute->relationship?->relatedCollection;
        }

        foreach ($relationshipQueries as $query) {
            $relatedCollectionId = $relatedCollections[$query->getAttribute()] ?? null;
            $selects = \array_filter($query->getValues(), static fn (mixed $inner): bool => $inner instanceof Query && $inner->getMethod() === Method::Select);

            if ($relatedCollectionId === null || $selects === []) {
                continue;
            }

            $related = $this->silent(fn () => $this->findCollection($relatedCollectionId));
            if ($related === null) {
                continue;
            }

            $validator = new SelectValidator(
                [...$related->attributes(), ...DocumentsValidator::internalAttributes()],
                $this->adapter->supports(Capability::DefinedAttributes),
                $this->profile()->sharedTables,
            );

            foreach ($selects as $select) {
                if (! $validator->isValid($select)) {
                    throw new QueryException('Invalid query: '.$validator->getDescription());
                }
            }
        }
    }

    /**
     * A bulk write changes the documents its filters match, which a relationship query does not narrow, so it is
     * refused there when queries are validated, and ignored when not.
     *
     * @param  array<Query>  $queries
     * @return array<Query>
     *
     * @throws QueryException
     */
    private function withoutRelationshipQueries(array $queries): array
    {
        $kept = [];

        foreach ($queries as $query) {
            if ($query->getMethod() !== Method::Relationship) {
                $kept[] = $query;

                continue;
            }

            if ($this->validation()->get()) {
                throw new QueryException('Invalid query: Invalid query method: '.Method::Relationship->value);
            }
        }

        return $kept;
    }

    /**
     * @param  array<Query>  $queries
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     *
     * @throws QueryException
     */
    private function validateDocumentsQueries(Document $collection, array $queries, ?array $joinedCollections = null): void
    {
        $joinedCollections ??= $this->resolveJoinedCollections($queries);
        $validator = $this->getQueriesValidator($collection, $queries, $joinedCollections);

        if ($joinedCollections !== []) {
            $validator->setJoinedCollections($joinedCollections);
        }

        if (! $validator->isValid($queries)) {
            throw new QueryException($validator->getDescription());
        }
    }

    /**
     * The collections the join queries name, each loaded once, by the id the join names it with. A
     * read resolves them once and hands them to validation, authorization, the adapter and decoding.
     *
     * @param  array<Query>  $queries
     * @return array<string, Collection>
     *
     * @throws QueryException
     */
    private function resolveJoinedCollections(array $queries): array
    {
        $collections = [];

        foreach ($queries as $query) {
            if (! $query->getMethod()->isJoin()) {
                continue;
            }

            $id = $query->getAttribute();
            if ($id === '' || isset($collections[$id])) {
                continue;
            }

            $collection = $this->silent(fn () => $this->findCollection($id));
            if ($collection === null) {
                throw new QueryException("Joined collection '{$id}' not found");
            }

            $collections[$id] = $collection;
        }

        return $collections;
    }

    /**
     * The parent side of a one-to-many relationship holds no column: each child stores the parent's ID under the
     * relationship's two-way key. A join condition whose left column is such an attribute compares the main `$id`
     * with that key instead, keeping its operator. The joins returned are copies; the caller's are left as given.
     *
     * @param  array<Query>  $queries
     * @return array<Query>
     */
    private static function resolveOneToManyJoins(Collection $collection, array $queries): array
    {
        $twoWayKeys = null;

        foreach ($queries as $index => $query) {
            if (! $query->getMethod()->isJoin()) {
                continue;
            }

            $twoWayKeys ??= self::oneToManyTwoWayKeys($collection);
            if ($twoWayKeys === []) {
                return $queries;
            }

            $resolved = null;
            foreach ($query->getJoinOnQueries() as $position => $condition) {
                $values = $condition->getValues();
                $left = $values[0] ?? null;
                if ($condition->getMethod() !== Method::On || ! \is_string($left) || ! isset($twoWayKeys[$left])) {
                    continue;
                }

                $values[0] = Document::ID;
                $values[2] = $twoWayKeys[$left];
                $resolved ??= clone $query;
                $resolved->getJoinOnQueries()[$position]->setValues($values);
            }

            if ($resolved !== null) {
                $queries[$index] = $resolved;
            }
        }

        return $queries;
    }

    /**
     * @return array<string, string> The two-way key of each one-to-many relationship the collection is the parent of
     */
    private static function oneToManyTwoWayKeys(Collection $collection): array
    {
        $twoWayKeys = [];
        foreach (self::relationshipAttributes($collection) as $attribute) {
            $relationship = $attribute->relationship;
            if (
                $relationship?->type === RelationshipType::OneToMany
                && $attribute->side === RelationshipSide::Parent
                && $relationship->twoWayKey !== null
                && $relationship->twoWayKey !== ''
            ) {
                $twoWayKeys[$attribute->key] = $relationship->twoWayKey;
            }
        }

        return $twoWayKeys;
    }

    /**
     * @param  array<Query>  $queries
     * @param  list<Attribute>  $relationships
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     * @return array{0: Document, 1: array<Query>, 2: bool}|null
     */
    private function prepareFilterJoinQueries(
        Document $collection,
        array $queries,
        array $relationships,
        bool $collectionGranted,
        ?array $joinedCollections = null,
    ): ?array {
        $parsed = Query::groupByType($queries);
        $filters = $parsed->filters;
        $joins = $parsed->joins;

        if (! empty($joins)) {
            if (! $this->adapter->supports(Capability::Joins)) {
                throw new QueryException('Join queries are not supported by this adapter');
            }

            $this->assertJoinCount($joins);

            $joinedCollections ??= $this->resolveJoinedCollections($joins);
            $collection = $this->withJoinIndexed($this->withJoinAuthorization(
                $collection,
                $this->authorizeJoins($joins, PermissionType::Read, $joinedCollections),
                $collectionGranted,
            ), $joins, $joinedCollections);
        }

        $queries = \array_merge($filters, $joins);
        if ($queries !== []) {
            $queries = $this->convertQueries($collection, $queries, $this->joinedCollectionsByAlias($joins, $joinedCollections));
        }

        $convertedQueries = $this->relationshipHook !== null
            ? $this->relationshipHook->convertQueries($relationships, $queries, $collection)
            : $queries;

        if ($convertedQueries === null) {
            return null;
        }

        return [$collection, $convertedQueries, $collectionGranted && empty($joins)];
    }

    /**
     * The join cap the Join validator enforces holds without validation too: every join is one
     * more table the engine plans and the permission filters check.
     *
     * @param  array<Query>  $joins
     *
     * @throws QueryException
     */
    private function assertJoinCount(array $joins): void
    {
        $validator = new JoinValidator();
        if (! $validator->isValidCount(\count($joins))) {
            throw new QueryException($validator->getDescription());
        }
    }

    /**
     * Set on the collection handed to the adapter for a join read when the caller
     * holds the collection-level permission, so its rows are not filtered per document.
     */
    public const string COLLECTION_GRANTED = 'collectionGranted';

    /**
     * Maps each joined table to whether the adapter filters its rows per document.
     */
    public const string JOIN_DOCUMENT_SECURITY = 'joinDocumentSecurity';

    /**
     * Each joined collection is authorized once, however many joins read it.
     *
     * @param  array<Query>  $joins
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     * @return array<string, bool>
     */
    private function authorizeJoins(array $joins, PermissionType $forPermission, ?array $joinedCollections = null): array
    {
        $joinedCollections ??= $this->resolveJoinedCollections($joins);
        $joinDocumentSecurity = [];
        $authorized = [];

        foreach ($joins as $joinQuery) {
            $joinCollectionId = $joinQuery->getAttribute();
            if (isset($authorized[$joinCollectionId])) {
                continue;
            }
            $authorized[$joinCollectionId] = true;

            $joinCollection = $joinedCollections[$joinCollectionId] ?? null;

            if ($joinCollection === null) {
                throw new QueryException("Joined collection '{$joinCollectionId}' not found");
            }

            $granted = $this->authorization->isValid(new Input($forPermission, $joinCollection->getPermissionsByType($forPermission)));
            $documentSecurity = (bool) $joinCollection->getAttribute('documentSecurity', false);

            if (! $granted && ! $documentSecurity) {
                throw new AuthorizationException("Unauthorized access to joined collection '{$joinCollectionId}'");
            }

            foreach ($this->joinDocumentSecurityKeys($joinCollectionId, $joinCollection) as $key) {
                $joinDocumentSecurity[$key] = ! $granted;
            }
        }

        return $joinDocumentSecurity;
    }

    /**
     * @return list<string>
     */
    private function joinDocumentSecurityKeys(string $joinCollectionId, Document $joinCollection): array
    {
        $keys = [
            $joinCollectionId,
            $joinCollection->getId(),
            $this->adapter->filter($joinCollectionId),
            $this->adapter->filter($joinCollection->getId()),
        ];

        return \array_values(\array_unique(\array_filter(
            $keys,
            static fn (string $key): bool => $key !== '',
        )));
    }

    /**
     * @param  array<string, bool>  $joinDocumentSecurity
     */
    private function withJoinAuthorization(Document $collection, array $joinDocumentSecurity, bool $collectionGranted): Document
    {
        if ($joinDocumentSecurity === []) {
            return $collection;
        }

        $adapterCollection = clone $collection;
        $adapterCollection->setAttribute(self::COLLECTION_GRANTED, $collectionGranted);
        $adapterCollection->setAttribute(self::JOIN_DOCUMENT_SECURITY, $joinDocumentSecurity);

        return $adapterCollection;
    }

    /**
     * Maps each joined collection, as its join query names it, to the attributes a join without a
     * select returns under the join's alias.
     */
    public const string JOIN_ATTRIBUTES = 'joinAttributes';

    /**
     * Maps each joined collection, as its join query names it, to the definitions of its JOIN_ATTRIBUTES, by key.
     */
    public const string JOIN_DEFINITIONS = 'joinDefinitions';

    /**
     * Relationship attributes are left out: only some sides of a relationship have a column, and a
     * join does not populate related documents.
     *
     * @param  array<Query>  $joins
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     */
    private function withJoinAttributes(Document $collection, array $joins, ?array $joinedCollections = null): Document
    {
        if ($joins === []) {
            return $collection;
        }

        $joinedCollections ??= $this->resolveJoinedCollections($joins);

        $joinAttributes = [];
        $joinDefinitions = [];
        foreach ($joins as $join) {
            $joinCollectionId = $join->getAttribute();
            if (isset($joinAttributes[$joinCollectionId])) {
                continue;
            }

            $keys = [];
            $definitions = [];
            if (isset($joinedCollections[$joinCollectionId])) {
                foreach (Collection::fromDocument($joinedCollections[$joinCollectionId])->attributes() as $attribute) {
                    if ($attribute->relationship === null) {
                        $keys[] = $attribute->key;
                        $definitions[$attribute->key] = $attribute;
                    }
                }
            }
            $joinAttributes[$joinCollectionId] = $keys;
            $joinDefinitions[$joinCollectionId] = $definitions;
        }

        $adapterCollection = clone $collection;
        $adapterCollection->setAttribute(self::JOIN_ATTRIBUTES, $joinAttributes);
        $adapterCollection->setAttribute(self::JOIN_DEFINITIONS, $joinDefinitions);

        return $adapterCollection;
    }

    /**
     * Under shared tables, maps each joined collection, as its join query names it, to the attributes one of its key
     * or unique indexes leads with: the ones a join can look its rows up by.
     */
    public const string JOIN_INDEXED = 'joinIndexed';

    private const array LOOKUP_INDEX_TYPES = [IndexType::Key, IndexType::Index, IndexType::Unique];

    /**
     * @param  array<Query>  $joins
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     */
    private function withJoinIndexed(Document $collection, array $joins, ?array $joinedCollections = null): Document
    {
        if ($joins === [] || ! $this->adapter->hasSharedTables()) {
            return $collection;
        }

        $joinedCollections ??= $this->resolveJoinedCollections($joins);

        $joinIndexed = [];
        foreach ($joins as $join) {
            $joinCollectionId = $join->getAttribute();
            if (isset($joinIndexed[$joinCollectionId]) || ! isset($joinedCollections[$joinCollectionId])) {
                continue;
            }

            $leads = [];
            foreach (Collection::fromDocument($joinedCollections[$joinCollectionId])->indexes() as $index) {
                if (\in_array($index->type, self::LOOKUP_INDEX_TYPES, true) && isset($index->attributes[0])) {
                    $leads[] = $index->attributes[0];
                }
            }
            $joinIndexed[$joinCollectionId] = \array_values(\array_unique($leads));
        }

        $adapterCollection = clone $collection;
        $adapterCollection->setAttribute(self::JOIN_INDEXED, $joinIndexed);

        return $adapterCollection;
    }

    /**
     * The collection each join reads, by the alias its values come back under.
     *
     * @param  array<Query>  $joins
     * @param  array<string, Document>|null  $joinedCollections  The collection each join names, by its id
     * @return array<string, Document>
     */
    private function joinedCollectionsByAlias(array $joins, ?array $joinedCollections = null): array
    {
        if ($joins === []) {
            return [];
        }

        $joinedCollections ??= $this->resolveJoinedCollections($joins);

        $collections = [];
        foreach ($joins as $join) {
            $collections[$join->getAlias()] = $joinedCollections[$join->getAttribute()] ?? new Document();
        }

        return $collections;
    }

    /**
     * The `alias.$id` of each join whose attributes a select names without it or `alias.*`, when an
     * outer join can leave a joined row unmatched: the joined `$id` is what tells an unmatched row
     * from a matched one when the row is decoded, so it is selected for that and left out of the
     * result.
     *
     * @param  array<Query>  $selects
     * @param  array<Query>  $joins
     * @param  array<string, Document>  $joinedCollections  The collection each join alias reads
     * @return list<string>
     */
    private function outerJoinIdSelections(array $selects, array $joins, array $joinedCollections): array
    {
        if ($selects === [] || $joinedCollections === []) {
            return [];
        }

        $outer = false;
        foreach ($joins as $join) {
            if (\in_array($join->getMethod(), [Method::LeftJoin, Method::RightJoin, Method::FullOuterJoin], true)) {
                $outer = true;
                break;
            }
        }
        if (! $outer) {
            return [];
        }

        $selectedAliases = [];
        foreach ($selects as $select) {
            foreach ($select->getValues() as $value) {
                if (! \is_string($value)) {
                    continue;
                }
                if ($value === '*') {
                    return [];
                }
                $dot = \strpos($value, '.');
                if ($dot !== false) {
                    $selectedAliases[\substr($value, 0, $dot)][\substr($value, $dot + 1)] = true;
                }
            }
        }

        $ids = [];
        foreach ($selectedAliases as $alias => $attributes) {
            if (isset($joinedCollections[$alias]) && ! isset($attributes[Document::ID]) && ! isset($attributes['*'])) {
                $ids[] = $alias.'.'.Document::ID;
            }
        }

        return $ids;
    }

    /**
     * The attributes a read returns: those its selects name and, unless it is distinct, the internal attributes every
     * document carries. A distinct row is not a stored document, so it carries only the attributes it selects.
     *
     * @param  array<Query>  $queries
     * @return array<string>
     */
    private function validateSelections(Document $collection, array $queries, bool $distinct = false): array
    {
        if (empty($queries)) {
            return [];
        }

        /** @var array<string> $selections */
        $selections = [];
        /** @var array<string> $relationshipSelections */
        $relationshipSelections = [];

        foreach ($queries as $query) {
            if ($query->getMethod() == Method::Select) {
                foreach ($query->getValues() as $value) {
                    if (! \is_string($value)) {
                        throw new QueryException('Select queries must contain only string attributes.');
                    }

                    $strVal = $value;
                    if (\str_contains($strVal, '.')) {
                        $relationshipSelections[] = $strVal;

                        continue;
                    }
                    $selections[] = $strVal;
                }
            }
        }

        // Allow querying internal attributes
        /** @var array<string> $keys */
        $keys = \array_map(
            static fn (Attribute $attribute): string => $attribute->key,
            $this->internalAttributes()
        );

        foreach (Collection::fromDocument($collection)->attributes() as $attribute) {
            if ($attribute->relationship === null) {
                $keys[] = $attribute->key;
            }
        }
        if ($this->adapter->supports(Capability::DefinedAttributes)) {
            $invalid = \array_diff($selections, $keys);
            if (! empty($invalid) && ! \in_array('*', $invalid)) {
                throw new QueryException('Cannot select attributes: '.\implode(', ', $invalid));
            }
        }

        $selections = \array_merge($selections, $relationshipSelections);

        if ($distinct) {
            return \array_values(\array_unique($selections));
        }

        $selections[] = Document::ID;
        $selections[] = Document::SEQUENCE;
        $selections[] = Document::COLLECTION;
        $selections[] = Document::CREATED_AT;
        $selections[] = Document::UPDATED_AT;
        $selections[] = Document::PERMISSIONS;

        return \array_values(\array_unique($selections));
    }

    /**
     * @param  array<mixed>  $queries
     *
     * @throws QueryException
     */
    private function checkQueryTypes(array $queries): void
    {
        foreach ($queries as $query) {
            if (! $query instanceof Query) {
                throw new QueryException('Invalid query type: "'.\gettype($query).'". Expected instances of "'.Query::class.'"');
            }

            if ($query->isNested()) {
                $this->checkQueryTypes($query->getValues());
            }
        }
    }

    /**
     * The queries a read uses: the given ones as each {@see Queries} hook rewrote them, in registration order.
     *
     * @param  array<Query>  $queries
     * @return array<Query>
     *
     * @throws QueryException When a query, given or rewritten, is not a {@see Query}
     */
    private function rewriteQueries(Event $event, Collection $collection, array $queries): array
    {
        if ($this->queryHooks === [] || $collection->getId() === self::METADATA || ! $this->rewriting()->get()) {
            return $queries;
        }

        $this->checkQueryTypes($queries);

        foreach ($this->queryHooks as $hook) {
            $queries = \array_values($hook->rewrite($event, $collection, $queries));
        }

        $this->checkQueryTypes($queries);

        return $queries;
    }

    private function castBefore(Document $collection, Document $document): Document
    {
        if (! $this->adapterHasFeature(Feature\Casting::class)) {
            return $document;
        }

        return $this->adapter->castBefore($collection, $document);
    }

    /**
     * A single read returns `$sequence` ahead of `$id`, in the key order 7.x returned it on every adapter.
     */
    private static function placeSequenceBeforeId(Document $document): void
    {
        if (! $document->offsetExists(Document::SEQUENCE) || ! $document->offsetExists(Document::ID)) {
            return;
        }

        $ordered = [];
        foreach ($document as $key => $value) {
            if ($key === Document::SEQUENCE) {
                continue;
            }
            if ($key === Document::ID) {
                $ordered[Document::SEQUENCE] = $document->offsetGet(Document::SEQUENCE);
            }
            $ordered[$key] = $value;
        }

        $document->exchangeArray($ordered);
    }

    private function castAfterDocument(Document $collection, Document $document): Document
    {
        if (! $this->adapterHasFeature(Feature\Casting::class)) {
            return $document;
        }

        return $this->adapter->castAfter($collection, [$document])[0];
    }

    /**
     * @param  array<Document>  $documents
     * @return array<Document>
     */
    private function castAfter(Document $collection, array $documents): array
    {
        if ($documents === [] || ! $this->adapterHasFeature(Feature\Casting::class)) {
            return $documents;
        }

        return $this->adapter->castAfter($collection, $documents);
    }
}
