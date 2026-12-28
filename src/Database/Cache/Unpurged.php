<?php

namespace Utopia\Database\Cache;

use Utopia\Cache\Cache;

/**
 * A cached document that could not be purged after its write was stored.
 */
final readonly class Unpurged
{
    /**
     * @param  string  $document  Cache key of the document
     * @param  string  $collection  Cache key of its collection, whose epoch the cached document is checked against
     * @param  string  $definition  Cache key of the collection's definition, empty for a definition, which has no epoch
     * @param  int  $timeout  Seconds after which a writer registered with the epoch is treated as abandoned
     */
    public function __construct(
        private Cache $cache,
        public string $document,
        public string $collection,
        public string $definition,
        private int $timeout,
        public int $failedAt,
    ) {
    }

    public function purge(): void
    {
        $this->cache->purge($this->document);
    }

    /**
     * Give the collection a new epoch, which no document cached before it survives.
     */
    public function retire(): void
    {
        $mutation = new Mutation($this->cache);
        $token = \time().'.'.\bin2hex(\random_bytes(16));

        $mutation->begin($this->collection, $token, $this->timeout);
        $this->cache->purge($this->definition);
        $mutation->finish($this->collection, $token, $this->timeout);
        $this->cache->purge($this->definition);
    }
}
