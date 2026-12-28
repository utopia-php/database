<?php

namespace Utopia\Database\Filter;

/**
 * How the document cache holds what a filter decodes. A filter without one has its decoded value cached.
 */
enum Caching
{
    /**
     * The cache holds the value as it is stored, and every read of the cached document decodes it.
     */
    case Stored;

    /**
     * The filter decodes to documents whose collections have attributes cached as stored. The documents are cached
     * with those values as stored, and the filter does not run again when they are read from the cache.
     */
    case Embedded;
}
