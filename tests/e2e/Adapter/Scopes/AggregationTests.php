<?php

namespace Tests\E2E\Adapter\Scopes;

use PHPUnit\Framework\Attributes\DataProvider;
use Throwable;
use Utopia\Database\Adapter\Feature;
use Utopia\Database\Adapter\MariaDB;
use Utopia\Database\Adapter\MySQL;
use Utopia\Database\Adapter\Postgres;
use Utopia\Database\Adapter\SQL;
use Utopia\Database\Adapter\SQLite;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Limit as LimitException;
use Utopia\Database\Exception\NotFound as NotFoundException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Relationship;
use Utopia\Database\Role;
use Utopia\Query\Method;

trait AggregationTests
{
    /** @var array<string, bool> */
    private static array $createdProductCollections = [];
    private static string $aggWorkerSuffix = '';

    private function getAggSuffix(): string
    {
        if (self::$aggWorkerSuffix === '') {
            self::$aggWorkerSuffix = '_' . substr(uniqid(), -6);
        }

        return self::$aggWorkerSuffix;
    }

    /**
     * @param  Document|array<string, mixed>  $row
     */
    private function numericAttribute(Document|array $row, string $key): float
    {
        $value = $row[$key] ?? null;
        $this->assertIsNumeric($value);

        return (float) $value;
    }

    /**
     * @param  Document|array<string, mixed>  $row
     */
    private function intAttribute(Document|array $row, string $key): int
    {
        $value = $row[$key] ?? null;
        $this->assertIsNumeric($value);

        return (int) $value;
    }

    private function createProducts(Database $database, string $collection = 'agg_products'): void
    {
        if (isset(self::$createdProductCollections[$collection])) {
            return;
        }

        if ($database->collectionExists($collection)) {
            self::$createdProductCollections[$collection] = true;
            return;
        }

        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 100, required: true));
        $database->createAttribute($collection, Attribute::string(key: 'category', size: 50, required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'price', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'stock', required: true));
        $database->createAttribute($collection, Attribute::double(key: 'rating', default: 0.0));

        $products = [
            ['$id' => 'laptop', 'name' => 'Laptop', 'category' => 'electronics', 'price' => 1200, 'stock' => 50, 'rating' => 4.5],
            ['$id' => 'phone', 'name' => 'Phone', 'category' => 'electronics', 'price' => 800, 'stock' => 100, 'rating' => 4.2],
            ['$id' => 'tablet', 'name' => 'Tablet', 'category' => 'electronics', 'price' => 500, 'stock' => 75, 'rating' => 3.8],
            ['$id' => 'shirt', 'name' => 'Shirt', 'category' => 'clothing', 'price' => 30, 'stock' => 200, 'rating' => 4.0],
            ['$id' => 'pants', 'name' => 'Pants', 'category' => 'clothing', 'price' => 50, 'stock' => 150, 'rating' => 3.5],
            ['$id' => 'jacket', 'name' => 'Jacket', 'category' => 'clothing', 'price' => 120, 'stock' => 80, 'rating' => 4.7],
            ['$id' => 'novel', 'name' => 'Novel', 'category' => 'books', 'price' => 15, 'stock' => 300, 'rating' => 4.8],
            ['$id' => 'textbook', 'name' => 'Textbook', 'category' => 'books', 'price' => 60, 'stock' => 40, 'rating' => 3.2],
            ['$id' => 'comic', 'name' => 'Comic', 'category' => 'books', 'price' => 10, 'stock' => 500, 'rating' => 4.1],
        ];

        foreach ($products as $product) {
            $database->createDocument($collection, new Document(array_merge($product, [
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ])));
        }
    }

    private function createOrders(Database $database, string $collection = 'agg_orders'): void
    {
        if ($database->collectionExists($collection)) {
            $database->deleteCollection($collection);
        }

        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'product_uid', required: true));
        $database->createAttribute($collection, Attribute::string(key: 'customer_uid', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'quantity', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'total', required: true));
        $database->createAttribute($collection, Attribute::string(key: 'status', size: 20, required: true));

        $orders = [
            ['$id' => 'ord1', 'product_uid' => 'laptop', 'customer_uid' => 'alice', 'quantity' => 1, 'total' => 1200, 'status' => 'completed'],
            ['$id' => 'ord2', 'product_uid' => 'phone', 'customer_uid' => 'alice', 'quantity' => 2, 'total' => 1600, 'status' => 'completed'],
            ['$id' => 'ord3', 'product_uid' => 'shirt', 'customer_uid' => 'alice', 'quantity' => 3, 'total' => 90, 'status' => 'pending'],
            ['$id' => 'ord4', 'product_uid' => 'laptop', 'customer_uid' => 'bob', 'quantity' => 1, 'total' => 1200, 'status' => 'completed'],
            ['$id' => 'ord5', 'product_uid' => 'novel', 'customer_uid' => 'bob', 'quantity' => 5, 'total' => 75, 'status' => 'completed'],
            ['$id' => 'ord6', 'product_uid' => 'tablet', 'customer_uid' => 'charlie', 'quantity' => 1, 'total' => 500, 'status' => 'cancelled'],
            ['$id' => 'ord7', 'product_uid' => 'jacket', 'customer_uid' => 'charlie', 'quantity' => 2, 'total' => 240, 'status' => 'completed'],
            ['$id' => 'ord8', 'product_uid' => 'phone', 'customer_uid' => 'diana', 'quantity' => 1, 'total' => 800, 'status' => 'pending'],
            ['$id' => 'ord9', 'product_uid' => 'pants', 'customer_uid' => 'diana', 'quantity' => 4, 'total' => 200, 'status' => 'completed'],
            ['$id' => 'ord10', 'product_uid' => 'comic', 'customer_uid' => 'diana', 'quantity' => 10, 'total' => 100, 'status' => 'completed'],
        ];

        foreach ($orders as $order) {
            $database->createDocument($collection, new Document(array_merge($order, [
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ])));
        }
    }

    private function createCustomers(Database $database, string $collection = 'agg_customers'): void
    {
        if ($database->collectionExists($collection)) {
            $database->deleteCollection($collection);
        }

        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 100, required: true));
        $database->createAttribute($collection, Attribute::string(key: 'email', size: 200, required: true));
        $database->createAttribute($collection, Attribute::string(key: 'country', size: 50, required: true));
        $database->createAttribute($collection, Attribute::string(key: 'tier', size: 20, required: true));

        $customers = [
            ['$id' => 'alice', 'name' => 'Alice', 'email' => 'alice@test.com', 'country' => 'US', 'tier' => 'premium'],
            ['$id' => 'bob', 'name' => 'Bob', 'email' => 'bob@test.com', 'country' => 'US', 'tier' => 'basic'],
            ['$id' => 'charlie', 'name' => 'Charlie', 'email' => 'charlie@test.com', 'country' => 'UK', 'tier' => 'vip'],
            ['$id' => 'diana', 'name' => 'Diana', 'email' => 'diana@test.com', 'country' => 'UK', 'tier' => 'premium'],
            ['$id' => 'eve', 'name' => 'Eve', 'email' => 'eve@test.com', 'country' => 'DE', 'tier' => 'basic'],
        ];

        foreach ($customers as $customer) {
            $database->createDocument($collection, new Document(array_merge($customer, [
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ])));
        }
    }

    private function createReviews(Database $database, string $collection = 'agg_reviews'): void
    {
        if ($database->collectionExists($collection)) {
            $database->deleteCollection($collection);
        }

        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'product_uid', required: true));
        $database->createAttribute($collection, Attribute::string(key: 'customer_uid', required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'score', required: true));
        $database->createAttribute($collection, Attribute::string(key: 'comment', size: 500, default: ''));

        $reviews = [
            ['product_uid' => 'laptop', 'customer_uid' => 'alice', 'score' => 5, 'comment' => 'Excellent'],
            ['product_uid' => 'laptop', 'customer_uid' => 'bob', 'score' => 4, 'comment' => 'Good'],
            ['product_uid' => 'laptop', 'customer_uid' => 'charlie', 'score' => 3, 'comment' => 'Average'],
            ['product_uid' => 'phone', 'customer_uid' => 'alice', 'score' => 4, 'comment' => 'Nice'],
            ['product_uid' => 'phone', 'customer_uid' => 'diana', 'score' => 5, 'comment' => 'Great'],
            ['product_uid' => 'shirt', 'customer_uid' => 'bob', 'score' => 2, 'comment' => 'Poor fit'],
            ['product_uid' => 'shirt', 'customer_uid' => 'charlie', 'score' => 4, 'comment' => 'Nice fabric'],
            ['product_uid' => 'novel', 'customer_uid' => 'diana', 'score' => 5, 'comment' => 'Loved it'],
            ['product_uid' => 'novel', 'customer_uid' => 'alice', 'score' => 5, 'comment' => 'Must read'],
            ['product_uid' => 'novel', 'customer_uid' => 'eve', 'score' => 4, 'comment' => 'Good story'],
            ['product_uid' => 'jacket', 'customer_uid' => 'charlie', 'score' => 5, 'comment' => 'Perfect'],
            ['product_uid' => 'textbook', 'customer_uid' => 'eve', 'score' => 1, 'comment' => 'Boring'],
        ];

        foreach ($reviews as $review) {
            $database->createDocument($collection, new Document(array_merge($review, [
                '$permissions' => [
                    Permission::read(Role::any()),
                    Permission::update(Role::any()),
                    Permission::delete(Role::any()),
                ],
            ])));
        }
    }

    /**
     * @param  array<string>  $collections
     */
    private function cleanupAggCollections(Database $database, array $collections): void
    {
        foreach ($collections as $col) {
            if ($database->collectionExists($col)) {
                $database->deleteCollection($col);
            }
        }
    }

    public function testCountAll(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'cnt_all');
        $results = $database->aggregate('cnt_all', [Query::count('*', 'total')]);
        $this->assertCount(1, $results);
        $this->assertEquals(9, $results[0]['total']);
        $database->deleteCollection('cnt_all');
    }

    public function testCountWithAlias(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'cnt_alias');
        $results = $database->aggregate('cnt_alias', [Query::count('*', 'num_products')]);
        $this->assertCount(1, $results);
        $this->assertEquals(9, $results[0]['num_products']);
        $database->deleteCollection('cnt_alias');
    }

    public function testCountWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'cnt_filter');

        $results = $database->aggregate('cnt_filter', [
            Query::equal('category', ['electronics']),
            Query::count('*', 'total'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals(3, $results[0]['total']);

        $results = $database->aggregate('cnt_filter', [
            Query::equal('category', ['clothing']),
            Query::count('*', 'total'),
        ]);
        $this->assertEquals(3, $results[0]['total']);

        $results = $database->aggregate('cnt_filter', [
            Query::greaterThan('price', 100),
            Query::count('*', 'total'),
        ]);
        $this->assertEquals(4, $results[0]['total']);

        $database->deleteCollection('cnt_filter');
    }

    public function testCountEmptyCollection(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $col = 'cnt_empty';
        if ($database->collectionExists($col)) {
            $database->deleteCollection($col);
        }
        $database->createCollection(Collection::create(id: $col, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($col, Attribute::integer(key: 'value', required: true));

        $results = $database->aggregate($col, [Query::count('*', 'total')]);
        $this->assertCount(1, $results);
        $this->assertEquals(0, $results[0]['total']);

        $database->deleteCollection($col);
    }

    public function testCountWithMultipleFilters(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'cnt_multi');

        $results = $database->aggregate('cnt_multi', [
            Query::equal('category', ['electronics']),
            Query::greaterThan('price', 600),
            Query::count('*', 'total'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals(2, $results[0]['total']);

        $database->deleteCollection('cnt_multi');
    }

    public function testCountDistinct(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'cnt_distinct');
        $results = $database->aggregate('cnt_distinct', [Query::countDistinct('category', 'unique_cats')]);
        $this->assertCount(1, $results);
        $this->assertEquals(3, $results[0]['unique_cats']);
        $database->deleteCollection('cnt_distinct');
    }

    public function testCountDistinctWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'cnt_dist_f');
        $results = $database->aggregate('cnt_dist_f', [
            Query::greaterThan('price', 50),
            Query::countDistinct('category', 'unique_cats'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals(3, $results[0]['unique_cats']);
        $database->deleteCollection('cnt_dist_f');
    }

    public function testSumAll(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'sum_all');
        $results = $database->aggregate('sum_all', [Query::sum('price', 'total_price')]);
        $this->assertCount(1, $results);
        $this->assertEquals(2785, $results[0]['total_price']);
        $database->deleteCollection('sum_all');
    }

    public function testSumWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'sum_filt');
        $results = $database->aggregate('sum_filt', [
            Query::equal('category', ['electronics']),
            Query::sum('price', 'total'),
        ]);
        $this->assertEquals(2500, $results[0]['total']);
        $database->deleteCollection('sum_filt');
    }

    public function testSumEmptyResult(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'sum_empty');
        $results = $database->aggregate('sum_empty', [
            Query::equal('category', ['nonexistent']),
            Query::sum('price', 'total'),
        ]);
        $this->assertCount(1, $results);
        $this->assertNull($results[0]['total']);
        $database->deleteCollection('sum_empty');
    }

    public function testSumOfStock(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'sum_stock');
        $results = $database->aggregate('sum_stock', [Query::sum('stock', 'total_stock')]);
        $this->assertEquals(1495, $results[0]['total_stock']);
        $database->deleteCollection('sum_stock');
    }

    public function testAvgAll(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'avg_all');
        $results = $database->aggregate('avg_all', [Query::avg('price', 'avg_price')]);
        $this->assertCount(1, $results);
        $this->assertEqualsWithDelta(309.44, $this->numericAttribute($results[0], 'avg_price'), 1.0);
        $database->deleteCollection('avg_all');
    }

    public function testAvgWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'avg_filt');
        $results = $database->aggregate('avg_filt', [
            Query::equal('category', ['electronics']),
            Query::avg('price', 'avg_price'),
        ]);
        $this->assertEqualsWithDelta(833.33, $this->numericAttribute($results[0], 'avg_price'), 1.0);
        $database->deleteCollection('avg_filt');
    }

    public function testAvgOfRating(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'avg_rating');
        $results = $database->aggregate('avg_rating', [Query::avg('rating', 'avg_rating')]);
        $this->assertEqualsWithDelta(4.09, $this->numericAttribute($results[0], 'avg_rating'), 0.1);
        $database->deleteCollection('avg_rating');
    }

    public function testMinAll(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'min_all');
        $results = $database->aggregate('min_all', [Query::min('price', 'min_price')]);
        $this->assertEquals(10, $results[0]['min_price']);
        $database->deleteCollection('min_all');
    }

    public function testMinWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'min_filt');
        $results = $database->aggregate('min_filt', [
            Query::equal('category', ['electronics']),
            Query::min('price', 'cheapest'),
        ]);
        $this->assertEquals(500, $results[0]['cheapest']);
        $database->deleteCollection('min_filt');
    }

    public function testMaxAll(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'max_all');
        $results = $database->aggregate('max_all', [Query::max('price', 'max_price')]);
        $this->assertEquals(1200, $results[0]['max_price']);
        $database->deleteCollection('max_all');
    }

    public function testMaxWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'max_filt');
        $results = $database->aggregate('max_filt', [
            Query::equal('category', ['books']),
            Query::max('price', 'expensive'),
        ]);
        $this->assertEquals(60, $results[0]['expensive']);
        $database->deleteCollection('max_filt');
    }

    public function testMinMaxTogether(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'minmax');
        $results = $database->aggregate('minmax', [
            Query::min('price', 'cheapest'),
            Query::max('price', 'priciest'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals(10, $results[0]['cheapest']);
        $this->assertEquals(1200, $results[0]['priciest']);
        $database->deleteCollection('minmax');
    }

    public function testMultipleAggregationsTogether(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'multi_agg');
        $results = $database->aggregate('multi_agg', [
            Query::count('*', 'total_count'),
            Query::sum('price', 'total_price'),
            Query::avg('price', 'avg_price'),
            Query::min('price', 'min_price'),
            Query::max('price', 'max_price'),
        ]);

        $this->assertCount(1, $results);
        $this->assertEquals(9, $results[0]['total_count']);
        $this->assertEquals(2785, $results[0]['total_price']);
        $this->assertEqualsWithDelta(309.44, $this->numericAttribute($results[0], 'avg_price'), 1.0);
        $this->assertEquals(10, $results[0]['min_price']);
        $this->assertEquals(1200, $results[0]['max_price']);
        $database->deleteCollection('multi_agg');
    }

    public function testMultipleAggregationsWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'multi_agg_f');
        $results = $database->aggregate('multi_agg_f', [
            Query::equal('category', ['clothing']),
            Query::count('*', 'cnt'),
            Query::sum('price', 'total'),
            Query::avg('stock', 'avg_stock'),
        ]);

        $this->assertCount(1, $results);
        $this->assertEquals(3, $results[0]['cnt']);
        $this->assertEquals(200, $results[0]['total']);
        $this->assertEqualsWithDelta(143.33, $this->numericAttribute($results[0], 'avg_stock'), 1.0);
        $database->deleteCollection('multi_agg_f');
    }

    public function testGroupBySingleColumn(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'grp_single');
        $results = $database->aggregate('grp_single', [
            Query::count('*', 'cnt'),
            Query::groupBy(['category']),
        ]);

        $this->assertCount(3, $results);
        $mapped = [];
        foreach ($results as $doc) {
            $category = $doc['category'];
            $this->assertIsString($category);
            $mapped[$category] = $doc;
        }
        $this->assertEquals(3, $mapped['electronics']['cnt']);
        $this->assertEquals(3, $mapped['clothing']['cnt']);
        $this->assertEquals(3, $mapped['books']['cnt']);
        $database->deleteCollection('grp_single');
    }

    public function testGroupByWithSum(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'grp_sum');
        $results = $database->aggregate('grp_sum', [
            Query::sum('price', 'total_price'),
            Query::groupBy(['category']),
        ]);

        $mapped = [];
        foreach ($results as $doc) {
            $category = $doc['category'];
            $this->assertIsString($category);
            $mapped[$category] = $doc;
        }
        $this->assertEquals(2500, $mapped['electronics']['total_price']);
        $this->assertEquals(200, $mapped['clothing']['total_price']);
        $this->assertEquals(85, $mapped['books']['total_price']);
        $database->deleteCollection('grp_sum');
    }

    public function testGroupByWithAvg(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'grp_avg');
        $results = $database->aggregate('grp_avg', [
            Query::avg('price', 'avg_price'),
            Query::groupBy(['category']),
        ]);

        $mapped = [];
        foreach ($results as $doc) {
            $category = $doc['category'];
            $this->assertIsString($category);
            $value = $doc['avg_price'];
            $this->assertIsNumeric($value);
            $mapped[$category] = (float) $value;
        }
        $this->assertEqualsWithDelta(833.33, $mapped['electronics'], 1.0);
        $this->assertEqualsWithDelta(66.67, $mapped['clothing'], 1.0);
        $this->assertEqualsWithDelta(28.33, $mapped['books'], 1.0);
        $database->deleteCollection('grp_avg');
    }

    public function testGroupByWithMinMax(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'grp_minmax');
        $results = $database->aggregate('grp_minmax', [
            Query::min('price', 'cheapest'),
            Query::max('price', 'priciest'),
            Query::groupBy(['category']),
        ]);

        $mapped = [];
        foreach ($results as $doc) {
            $category = $doc['category'];
            $this->assertIsString($category);
            $mapped[$category] = $doc;
        }
        $this->assertEquals(500, $mapped['electronics']['cheapest']);
        $this->assertEquals(1200, $mapped['electronics']['priciest']);
        $this->assertEquals(30, $mapped['clothing']['cheapest']);
        $this->assertEquals(120, $mapped['clothing']['priciest']);
        $this->assertEquals(10, $mapped['books']['cheapest']);
        $this->assertEquals(60, $mapped['books']['priciest']);
        $database->deleteCollection('grp_minmax');
    }

    public function testGroupByWithMultipleAggregations(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'grp_multi');
        $results = $database->aggregate('grp_multi', [
            Query::count('*', 'cnt'),
            Query::sum('price', 'total'),
            Query::avg('rating', 'avg_rating'),
            Query::min('stock', 'min_stock'),
            Query::max('stock', 'max_stock'),
            Query::groupBy(['category']),
        ]);

        $this->assertCount(3, $results);
        $mapped = [];
        foreach ($results as $doc) {
            $category = $doc['category'];
            $this->assertIsString($category);
            $mapped[$category] = $doc;
        }

        $this->assertEquals(3, $mapped['electronics']['cnt']);
        $this->assertEquals(2500, $mapped['electronics']['total']);
        $this->assertEquals(50, $mapped['electronics']['min_stock']);
        $this->assertEquals(100, $mapped['electronics']['max_stock']);

        $this->assertEquals(3, $mapped['books']['cnt']);
        $this->assertEquals(85, $mapped['books']['total']);
        $this->assertEquals(40, $mapped['books']['min_stock']);
        $this->assertEquals(500, $mapped['books']['max_stock']);

        $database->deleteCollection('grp_multi');
    }

    public function testGroupByWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'grp_filt');
        $results = $database->aggregate('grp_filt', [
            Query::greaterThan('price', 50),
            Query::count('*', 'cnt'),
            Query::groupBy(['category']),
        ]);

        $mapped = [];
        foreach ($results as $doc) {
            $category = $doc['category'];
            $this->assertIsString($category);
            $mapped[$category] = $doc;
        }
        $this->assertEquals(3, $mapped['electronics']['cnt']);
        $this->assertEquals(1, $mapped['clothing']['cnt']);
        $this->assertEquals(1, $mapped['books']['cnt']);
        $database->deleteCollection('grp_filt');
    }

    public function testGroupByOrdersStatus(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createOrders($database, 'grp_status');
        $results = $database->aggregate('grp_status', [
            Query::count('*', 'cnt'),
            Query::sum('total', 'revenue'),
            Query::groupBy(['status']),
        ]);

        $mapped = [];
        foreach ($results as $doc) {
            $status = $doc['status'];
            $this->assertIsString($status);
            $mapped[$status] = $doc;
        }
        $this->assertEquals(7, $mapped['completed']['cnt']);
        $this->assertEquals(2, $mapped['pending']['cnt']);
        $this->assertEquals(1, $mapped['cancelled']['cnt']);
        $database->deleteCollection('grp_status');
    }

    public function testGroupByCustomerOrders(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createOrders($database, 'grp_cust');
        $results = $database->aggregate('grp_cust', [
            Query::count('*', 'order_count'),
            Query::sum('total', 'total_spent'),
            Query::avg('total', 'avg_order'),
            Query::groupBy(['customer_uid']),
        ]);

        $this->assertCount(4, $results);
        $mapped = [];
        foreach ($results as $doc) {
            $customer_uid = $doc['customer_uid'];
            $this->assertIsString($customer_uid);
            $mapped[$customer_uid] = $doc;
        }
        $this->assertEquals(3, $mapped['alice']['order_count']);
        $this->assertEquals(2890, $mapped['alice']['total_spent']);
        $this->assertEquals(2, $mapped['bob']['order_count']);
        $this->assertEquals(1275, $mapped['bob']['total_spent']);
        $database->deleteCollection('grp_cust');
    }

    public function testHavingGreaterThan(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'having_gt');
        $results = $database->aggregate('having_gt', [
            Query::sum('price', 'total_price'),
            Query::groupBy(['category']),
            Query::having([Query::greaterThan('total_price', 100)]),
        ]);

        $this->assertCount(2, $results);
        $categories = array_map(fn ($d) => $d['category'], $results);
        $this->assertContains('electronics', $categories);
        $this->assertContains('clothing', $categories);
        $this->assertNotContains('books', $categories);
        $database->deleteCollection('having_gt');
    }

    public function testHavingLessThan(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'having_lt');
        $results = $database->aggregate('having_lt', [
            Query::count('*', 'cnt'),
            Query::sum('price', 'total'),
            Query::groupBy(['category']),
            Query::having([Query::lessThan('total', 500)]),
        ]);

        $this->assertCount(2, $results);
        $categories = array_map(fn ($d) => $d['category'], $results);
        $this->assertContains('clothing', $categories);
        $this->assertContains('books', $categories);
        $database->deleteCollection('having_lt');
    }

    public function testHavingWithCount(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createReviews($database, 'having_cnt');
        $results = $database->aggregate('having_cnt', [
            Query::count('*', 'review_count'),
            Query::groupBy(['product_uid']),
            Query::having([Query::greaterThanEqual('review_count', 3)]),
        ]);

        $productIds = array_map(fn ($d) => $d['product_uid'], $results);
        $this->assertContains('laptop', $productIds);
        $this->assertContains('novel', $productIds);
        $this->assertNotContains('jacket', $productIds);
        $database->deleteCollection('having_cnt');
    }

    public function testHavingComparesAliasesInsideLogicalGroups(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $collection = 'having_logical';
        $this->createProducts($database, $collection);

        $this->assertSame(['books', 'electronics'], $this->havingCategories($database, $collection, [Query::or([Query::greaterThan('total', 1000), Query::lessThan('total', 100)])]));
        $this->assertSame(['clothing', 'electronics'], $this->havingCategories($database, $collection, [Query::or([Query::greaterThan('total', 1000), Query::and([Query::equal('category', ['clothing']), Query::lessThan('total', 300)])])]));
        $this->assertSame(['books', 'electronics'], $this->havingCategories($database, $collection, [Query::or([Query::lessThan('cheapest', 12), Query::greaterThan('priciest', 1000)])]));
        $this->assertSame(['clothing'], $this->havingCategories($database, $collection, [Query::greaterThan('total', 100), Query::or([Query::lessThan('total', 1000), Query::equal('category', ['books'])])]));

        $database->deleteCollection($collection);
    }

    /**
     * @param  array<Query>  $having
     * @return array<mixed>
     */
    private function havingCategories(Database $database, string $collection, array $having): array
    {
        return \array_column($database->aggregate($collection, [
            Query::sum('price', 'total'),
            Query::min('price', 'cheapest'),
            Query::max('price', 'priciest'),
            Query::groupBy(['category']),
            Query::having($having),
            Query::orderAsc('category'),
        ]), 'category');
    }

    public function testInnerJoinBasic(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createOrders($database, 'ij_orders');
        $this->createCustomers($database, 'ij_customers');

        $results = $database->aggregate('ij_orders', [
            Query::join('ij_customers', 'j0', [Query::on('customer_uid', '$id')]),
            Query::count('*', 'total'),
        ]);

        $this->assertCount(1, $results);
        $this->assertEquals(10, $results[0]['total']);

        $this->cleanupAggCollections($database, ['ij_orders', 'ij_customers']);
    }

    public function testInnerJoinWithGroupBy(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createOrders($database, 'ij_grp_o');
        $this->createCustomers($database, 'ij_grp_c');

        $results = $database->aggregate('ij_grp_o', [
            Query::join('ij_grp_c', 'j0', [Query::on('customer_uid', '$id')]),
            Query::sum('total', 'total_spent'),
            Query::count('*', 'order_count'),
            Query::groupBy(['customer_uid']),
        ]);

        $this->assertCount(4, $results);
        $mapped = [];
        foreach ($results as $doc) {
            $customer_uid = $doc['customer_uid'];
            $this->assertIsString($customer_uid);
            $mapped[$customer_uid] = $doc;
        }
        $this->assertEquals(2890, $mapped['alice']['total_spent']);
        $this->assertEquals(3, $mapped['alice']['order_count']);
        $this->assertEquals(1275, $mapped['bob']['total_spent']);
        $this->assertEquals(2, $mapped['bob']['order_count']);

        $this->cleanupAggCollections($database, ['ij_grp_o', 'ij_grp_c']);
    }

    public function testInnerJoinWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createOrders($database, 'ij_filt_o');
        $this->createCustomers($database, 'ij_filt_c');

        $results = $database->aggregate('ij_filt_o', [
            Query::join('ij_filt_c', 'j0', [Query::on('customer_uid', '$id')]),
            Query::equal('status', ['completed']),
            Query::sum('total', 'revenue'),
            Query::groupBy(['customer_uid']),
        ]);

        $mapped = [];
        foreach ($results as $doc) {
            $customer_uid = $doc['customer_uid'];
            $this->assertIsString($customer_uid);
            $mapped[$customer_uid] = $doc;
        }
        $this->assertEquals(2800, $mapped['alice']['revenue']);
        $this->assertEquals(1275, $mapped['bob']['revenue']);
        $this->assertEquals(240, $mapped['charlie']['revenue']);
        $this->assertEquals(300, $mapped['diana']['revenue']);

        $this->cleanupAggCollections($database, ['ij_filt_o', 'ij_filt_c']);
    }

    public function testInnerJoinWithHaving(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createOrders($database, 'ij_hav_o');
        $this->createCustomers($database, 'ij_hav_c');

        $results = $database->aggregate('ij_hav_o', [
            Query::join('ij_hav_c', 'j0', [Query::on('customer_uid', '$id')]),
            Query::sum('total', 'total_spent'),
            Query::groupBy(['customer_uid']),
            Query::having([Query::greaterThan('total_spent', 1000)]),
        ]);

        $this->assertCount(3, $results);
        $customerIds = array_map(fn ($d) => $d['customer_uid'], $results);
        $this->assertContains('alice', $customerIds);
        $this->assertContains('bob', $customerIds);
        $this->assertContains('diana', $customerIds);

        $this->cleanupAggCollections($database, ['ij_hav_o', 'ij_hav_c']);
    }

    public function testInnerJoinProductReviewStats(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'ij_prs_p');
        $this->createReviews($database, 'ij_prs_r');

        $results = $database->aggregate('ij_prs_p', [
            Query::join('ij_prs_r', 'j0', [Query::on('$id', 'product_uid')]),
            Query::count('*', 'review_count'),
            Query::avg('score', 'avg_score'),
            Query::groupBy(['name']),
        ]);

        $mapped = [];
        foreach ($results as $doc) {
            $name = $doc['name'];
            $this->assertIsString($name);
            $mapped[$name] = $doc;
        }

        $this->assertEquals(3, $mapped['Laptop']['review_count']);
        $this->assertEqualsWithDelta(4.0, $this->numericAttribute($mapped['Laptop'], 'avg_score'), 0.1);
        $this->assertEquals(3, $mapped['Novel']['review_count']);
        $this->assertEqualsWithDelta(4.67, $this->numericAttribute($mapped['Novel'], 'avg_score'), 0.1);

        $this->cleanupAggCollections($database, ['ij_prs_p', 'ij_prs_r']);
    }

    public function testLeftJoinBasic(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'lj_basic_p');
        $this->createReviews($database, 'lj_basic_r');

        $results = $database->aggregate('lj_basic_p', [
            Query::leftJoin('lj_basic_r', 'j0', [Query::on('$id', 'product_uid')]),
            Query::count('*', 'review_count'),
            Query::groupBy(['name']),
        ]);

        $this->assertCount(9, $results);

        $mapped = [];
        foreach ($results as $doc) {
            $name = $doc['name'];
            $this->assertIsString($name);
            $mapped[$name] = $doc;
        }

        $this->assertEquals(3, $mapped['Laptop']['review_count']);
        $this->assertEquals(2, $mapped['Phone']['review_count']);
        $this->assertEquals(1, $mapped['Tablet']['review_count']);
        $this->assertEquals(1, $mapped['Comic']['review_count']);

        $this->cleanupAggCollections($database, ['lj_basic_p', 'lj_basic_r']);
    }

    public function testLeftJoinWithFilter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createProducts($database, 'lj_filt_p');
        $this->createOrders($database, 'lj_filt_o');

        $results = $database->aggregate('lj_filt_p', [
            Query::leftJoin('lj_filt_o', 'j0', [Query::on('$id', 'product_uid')]),
            Query::equal('category', ['electronics']),
            Query::count('*', 'order_count'),
            Query::sum('quantity', 'total_qty'),
            Query::groupBy(['name']),
        ]);

        $this->assertCount(3, $results);

        $mapped = [];
        foreach ($results as $doc) {
            $name = $doc['name'];
            $this->assertIsString($name);
            $mapped[$name] = $doc;
        }
        $this->assertEquals(2, $mapped['Laptop']['order_count']);
        $this->assertEquals(2, $mapped['Phone']['order_count']);

        $this->cleanupAggCollections($database, ['lj_filt_p', 'lj_filt_o']);
    }

    public function testLeftJoinCustomerOrderSummary(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $this->createCustomers($database, 'lj_cos_c');
        $this->createOrders($database, 'lj_cos_o');

        $results = $database->aggregate('lj_cos_c', [
            Query::leftJoin('lj_cos_o', 'j0', [Query::on('$id', 'customer_uid')]),
            Query::count('*', 'order_count'),
            Query::groupBy(['name']),
        ]);

        $this->assertCount(5, $results);

        $mapped = [];
        foreach ($results as $doc) {
            $name = $doc['name'];
            $this->assertIsString($name);
            $mapped[$name] = $doc;
        }

        $this->assertEquals(3, $mapped['Alice']['order_count']);
        $this->assertEquals(2, $mapped['Bob']['order_count']);
        $this->assertEquals(2, $mapped['Charlie']['order_count']);
        $this->assertEquals(3, $mapped['Diana']['order_count']);
        $this->assertEquals(1, $mapped['Eve']['order_count']);

        $this->cleanupAggCollections($database, ['lj_cos_c', 'lj_cos_o']);
    }

    public function testJoinAggregationWithPermissionsGrouped(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $cols = ['jp_apg_o', 'jp_apg_c'];
        $this->cleanupAggCollections($database, $cols);

        $database->createCollection(Collection::create(id: 'jp_apg_c', permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::read(Role::user('viewer'))]));
        $database->createAttribute('jp_apg_c', Attribute::string(key: 'name', size: 100, required: true));
        $database->createCollection(Collection::create(id: 'jp_apg_o', permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute('jp_apg_o', Attribute::string(key: 'customer_uid', required: true));
        $database->createAttribute('jp_apg_o', Attribute::integer(key: 'amount', required: true));

        foreach (['u1', 'u2'] as $uid) {
            $database->createDocument('jp_apg_c', new Document([
                '$id' => $uid, 'name' => 'User ' . $uid,
                '$permissions' => [Permission::read(Role::any()), Permission::read(Role::user('viewer'))],
            ]));
        }

        $database->createDocument('jp_apg_o', new Document([
            'customer_uid' => 'u1', 'amount' => 100,
            '$permissions' => [Permission::read(Role::user('viewer'))],
        ]));
        $database->createDocument('jp_apg_o', new Document([
            'customer_uid' => 'u1', 'amount' => 200,
            '$permissions' => [Permission::read(Role::user('viewer'))],
        ]));
        $database->createDocument('jp_apg_o', new Document([
            'customer_uid' => 'u2', 'amount' => 500,
            '$permissions' => [Permission::read(Role::user('admin'))],
        ]));
        $database->createDocument('jp_apg_o', new Document([
            'customer_uid' => 'u2', 'amount' => 50,
            '$permissions' => [Permission::read(Role::user('viewer'))],
        ]));

        $database->getAuthorization()->cleanRoles();
        $database->getAuthorization()->addRole(Role::user('viewer')->toString());

        $results = $database->aggregate('jp_apg_o', [
            Query::join('jp_apg_c', 'j0', [Query::on('customer_uid', '$id')]),
            Query::sum('amount', 'total'),
            Query::count('*', 'cnt'),
            Query::groupBy(['customer_uid']),
        ]);

        $this->assertCount(2, $results);
        $mapped = [];
        foreach ($results as $doc) {
            $customer_uid = $doc['customer_uid'];
            $this->assertIsString($customer_uid);
            $mapped[$customer_uid] = $doc;
        }
        $this->assertEquals(300, $mapped['u1']['total']);
        $this->assertEquals(2, $mapped['u1']['cnt']);
        $this->assertEquals(50, $mapped['u2']['total']);
        $this->assertEquals(1, $mapped['u2']['cnt']);

        $database->getAuthorization()->cleanRoles();
        $database->getAuthorization()->addRole('any');

        $this->cleanupAggCollections($database, $cols);
    }

    public function testLeftJoinPermissionFiltered(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $cols = ['jp_ljpf_p', 'jp_ljpf_r'];
        $this->cleanupAggCollections($database, $cols);

        $database->createCollection(Collection::create(id: 'jp_ljpf_p', permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute('jp_ljpf_p', Attribute::string(key: 'name', size: 100, required: true));
        $database->createCollection(Collection::create(id: 'jp_ljpf_r', permissions: [Permission::create(Role::any()), Permission::read(Role::any()), Permission::read(Role::user('tester'))]));
        $database->createAttribute('jp_ljpf_r', Attribute::string(key: 'product_uid', required: true));
        $database->createAttribute('jp_ljpf_r', Attribute::integer(key: 'score', required: true));

        $database->createDocument('jp_ljpf_p', new Document([
            '$id' => 'visible', 'name' => 'Visible Product',
            '$permissions' => [Permission::read(Role::user('tester'))],
        ]));
        $database->createDocument('jp_ljpf_p', new Document([
            '$id' => 'hidden', 'name' => 'Hidden Product',
            '$permissions' => [Permission::read(Role::user('admin'))],
        ]));

        foreach (['visible', 'visible', 'hidden'] as $pid) {
            $database->createDocument('jp_ljpf_r', new Document([
                'product_uid' => $pid, 'score' => 5,
                '$permissions' => [Permission::read(Role::any()), Permission::read(Role::user('tester'))],
            ]));
        }

        $database->getAuthorization()->cleanRoles();
        $database->getAuthorization()->addRole(Role::user('tester')->toString());

        $results = $database->aggregate('jp_ljpf_p', [
            Query::leftJoin('jp_ljpf_r', 'j0', [Query::on('$id', 'product_uid')]),
            Query::count('*', 'review_count'),
            Query::groupBy(['name']),
        ]);

        $this->assertCount(1, $results);
        $this->assertEquals('Visible Product', $results[0]['name']);
        $this->assertEquals(2, $results[0]['review_count']);

        $database->getAuthorization()->cleanRoles();
        $database->getAuthorization()->addRole('any');

        $this->cleanupAggCollections($database, $cols);
    }

    /**
     * @return array<string, array{string, string, string, string, array<Query>, int|float}>
     */
    public static function singleAggregationProvider(): array
    {
        return [
            'count all products' => ['cnt', 'count', '*', 'total', [], 9],
            'count electronics' => ['cnt', 'count', '*', 'total', [Query::equal('category', ['electronics'])], 3],
            'count clothing' => ['cnt', 'count', '*', 'total', [Query::equal('category', ['clothing'])], 3],
            'count books' => ['cnt', 'count', '*', 'total', [Query::equal('category', ['books'])], 3],
            'count price > 100' => ['cnt', 'count', '*', 'total', [Query::greaterThan('price', 100)], 4],
            'count price <= 50' => ['cnt', 'count', '*', 'total', [Query::lessThanEqual('price', 50)], 4],
            'sum all prices' => ['sum', 'sum', 'price', 'total', [], 2785],
            'sum electronics' => ['sum', 'sum', 'price', 'total', [Query::equal('category', ['electronics'])], 2500],
            'sum clothing' => ['sum', 'sum', 'price', 'total', [Query::equal('category', ['clothing'])], 200],
            'sum books' => ['sum', 'sum', 'price', 'total', [Query::equal('category', ['books'])], 85],
            'sum stock' => ['sum', 'sum', 'stock', 'total', [], 1495],
            'sum stock electronics' => ['sum', 'sum', 'stock', 'total', [Query::equal('category', ['electronics'])], 225],
            'min all price' => ['min', 'min', 'price', 'val', [], 10],
            'min electronics price' => ['min', 'min', 'price', 'val', [Query::equal('category', ['electronics'])], 500],
            'min clothing price' => ['min', 'min', 'price', 'val', [Query::equal('category', ['clothing'])], 30],
            'min books price' => ['min', 'min', 'price', 'val', [Query::equal('category', ['books'])], 10],
            'min stock' => ['min', 'min', 'stock', 'val', [], 40],
            'max all price' => ['max', 'max', 'price', 'val', [], 1200],
            'max electronics price' => ['max', 'max', 'price', 'val', [Query::equal('category', ['electronics'])], 1200],
            'max clothing price' => ['max', 'max', 'price', 'val', [Query::equal('category', ['clothing'])], 120],
            'max books price' => ['max', 'max', 'price', 'val', [Query::equal('category', ['books'])], 60],
            'max stock' => ['max', 'max', 'stock', 'val', [], 500],
            'count distinct categories' => ['cntd', 'countDistinct', 'category', 'val', [], 3],
            'count distinct price > 50' => ['cntd', 'countDistinct', 'category', 'val', [Query::greaterThan('price', 50)], 3],
        ];
    }

    /**
     * @param  array<Query>  $filters
     */
    #[DataProvider('singleAggregationProvider')]
    public function testSingleAggregation(string $collSuffix, string $method, string $attribute, string $alias, array $filters, int|float $expected): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $col = 'dp_agg_' . $collSuffix . $this->getAggSuffix();
        $this->createProducts($database, $col);

        $aggQuery = match ($method) {
            'count' => Query::count($attribute, $alias),
            'sum' => Query::sum($attribute, $alias),
            'avg' => Query::avg($attribute, $alias),
            'min' => Query::min($attribute, $alias),
            'max' => Query::max($attribute, $alias),
            'countDistinct' => Query::countDistinct($attribute, $alias),
            default => throw new \InvalidArgumentException('Unknown aggregation method: '.$method),
        };

        $queries = array_merge($filters, [$aggQuery]);
        $results = $database->aggregate($col, $queries);
        $this->assertCount(1, $results);

        if ($method === 'avg') {
            $this->assertEqualsWithDelta($expected, $this->numericAttribute($results[0], $alias), 1.0);
        } else {
            $this->assertEquals($expected, $results[0][$alias]);
        }
    }

    /**
     * @return array<string, array{string, array<Query>, int}>
     */
    public static function groupByCountProvider(): array
    {
        return [
            'group by category no filter' => ['category', [], 3],
            'group by category price > 50' => ['category', [Query::greaterThan('price', 50)], 3],
            'group by category price > 200' => ['category', [Query::greaterThan('price', 200)], 1],
        ];
    }

    /**
     * @param  array<Query>  $filters
     */
    #[DataProvider('groupByCountProvider')]
    public function testGroupByCount(string $groupCol, array $filters, int $expectedGroups): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $col = 'dp_grpby' . $this->getAggSuffix();
        $this->createProducts($database, $col);

        $queries = array_merge($filters, [
            Query::count('*', 'cnt'),
            Query::groupBy([$groupCol]),
        ]);
        $results = $database->aggregate($col, $queries);
        $this->assertCount($expectedGroups, $results);
    }

    /**
     * @return array<string, array{string, int}>
     */
    public static function orderStatusAggProvider(): array
    {
        return [
            'completed orders revenue' => ['completed', 4615],
            'pending orders revenue' => ['pending', 890],
            'cancelled orders revenue' => ['cancelled', 500],
        ];
    }

    #[DataProvider('orderStatusAggProvider')]
    public function testOrderStatusAggregation(string $status, int $expectedRevenue): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $col = 'dp_osa_' . $status;
        $this->createOrders($database, $col);

        $results = $database->aggregate($col, [
            Query::equal('status', [$status]),
            Query::sum('total', 'revenue'),
        ]);

        $this->assertCount(1, $results);
        $this->assertEquals($expectedRevenue, $results[0]['revenue']);
        $database->deleteCollection($col);
    }

    /**
     * @return array<string, array{string, string, int|float}>
     */
    public static function categoryAggProvider(): array
    {
        return [
            'electronics count' => ['electronics', 'count', 3],
            'electronics sum' => ['electronics', 'sum', 2500],
            'electronics min' => ['electronics', 'min', 500],
            'electronics max' => ['electronics', 'max', 1200],
            'clothing count' => ['clothing', 'count', 3],
            'clothing sum' => ['clothing', 'sum', 200],
            'clothing min' => ['clothing', 'min', 30],
            'clothing max' => ['clothing', 'max', 120],
            'books count' => ['books', 'count', 3],
            'books sum' => ['books', 'sum', 85],
            'books min' => ['books', 'min', 10],
            'books max' => ['books', 'max', 60],
        ];
    }

    #[DataProvider('categoryAggProvider')]
    public function testCategoryAggregation(string $category, string $method, int|float $expected): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $col = 'dp_cat_' . $category . '_' . $method;
        $this->createProducts($database, $col);

        $aggQuery = match ($method) {
            'count' => Query::count('*', 'val'),
            'sum' => Query::sum('price', 'val'),
            'min' => Query::min('price', 'val'),
            'max' => Query::max('price', 'val'),
            default => throw new \InvalidArgumentException('Unknown aggregation method: '.$method),
        };

        $results = $database->aggregate($col, [
            Query::equal('category', [$category]),
            $aggQuery,
        ]);
        $this->assertEquals($expected, $results[0]['val']);
        $database->deleteCollection($col);
    }

    /**
     * @return array<string, array{string, int}>
     */
    public static function reviewCountProvider(): array
    {
        return [
            'laptop reviews' => ['laptop', 3],
            'phone reviews' => ['phone', 2],
            'shirt reviews' => ['shirt', 2],
            'novel reviews' => ['novel', 3],
            'jacket reviews' => ['jacket', 1],
            'textbook reviews' => ['textbook', 1],
        ];
    }

    #[DataProvider('reviewCountProvider')]
    public function testReviewCounts(string $productId, int $expectedCount): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $col = 'dp_rc_' . $productId;
        $this->createReviews($database, $col);

        $results = $database->aggregate($col, [
            Query::equal('product_uid', [$productId]),
            Query::count('*', 'cnt'),
        ]);
        $this->assertEquals($expectedCount, $results[0]['cnt']);
        $database->deleteCollection($col);
    }

    /**
     * @return array<string, array{int, int}>
     */
    public static function priceRangeCountProvider(): array
    {
        return [
            'price 0-20' => [0, 20, 2],
            'price 0-50' => [0, 50, 4],
            'price 0-100' => [0, 100, 5],
            'price 50-200' => [50, 200, 3],
            'price 100-500' => [100, 500, 2],
            'price 500-1500' => [500, 1500, 3],
            'price 0-10000' => [0, 10000, 9],
        ];
    }

    #[DataProvider('priceRangeCountProvider')]
    public function testPriceRangeCount(int $min, int $max, int $expected): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();
            return;
        }

        $col = 'dp_prc_' . $min . '_' . $max;
        $this->createProducts($database, $col);

        $results = $database->aggregate($col, [
            Query::between('price', $min, $max),
            Query::count('*', 'cnt'),
        ]);
        $this->assertEquals($expected, $results[0]['cnt']);
        $database->deleteCollection($col);
    }

    /**
     * stddev() and variance() are the POPULATION statistic on every adapter.
     *
     * Bare SQL `STDDEV` / `VARIANCE` are population on MySQL and MariaDB and
     * sample on PostgreSQL, so the same query answered different numbers per
     * engine. The adapters now emit `STDDEV_POP` / `VAR_POP` explicitly, so
     * these must equal the stddevPop / varPop cases below over the same rows.
     */
    public function testStddevAndVarianceArePopulationOnEveryAdapter(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'stat_contract');

        $stddev = $database->aggregate('stat_contract', [Query::stddev('price', 'result')]);
        $this->assertCount(1, $stddev);
        $this->assertEqualsWithDelta(406.87456737949, $this->numericAttribute($stddev[0], 'result'), 0.5);
        $this->assertNotEqualsWithDelta(431.55564852957, $this->numericAttribute($stddev[0], 'result'), 0.5);

        $variance = $database->aggregate('stat_contract', [Query::variance('price', 'result')]);
        $this->assertCount(1, $variance);
        $this->assertEqualsWithDelta(165546.91358025, $this->numericAttribute($variance[0], 'result'), 1.0);
        $this->assertNotEqualsWithDelta(186240.27777778, $this->numericAttribute($variance[0], 'result'), 1.0);

        $database->deleteCollection('stat_contract');
    }

    /**
     * MariaDB and MySQL sent a double aggregate that overflowed as `0`, and MariaDB's STDDEV answered an overflowing
     * variance with NULL. An aggregate past the range of a double is refused on every engine instead of answered with
     * a wrong number.
     */
    public function testFloatAggregateOverflowIsRefused(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_overflow'.$this->getAggSuffix();
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'series', size: 20, required: true),
                Attribute::double(key: 'reading', required: true),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([['huge', 1e308], ['huge', 1e308], ['sunk', -1e308], ['sunk', -1e308], ['spread', 1e308], ['spread', -1e308], ['spread', 0.0], ['single', 1e308]] as [$series, $reading]) {
            $database->createDocument($collection, new Document([
                'series' => $series,
                'reading' => $reading,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        $overflows = [
            [Query::equal('series', ['huge']), Query::sum('reading', 'result')],
            [Query::equal('series', ['huge']), Query::avg('reading', 'result')],
            [Query::equal('series', ['sunk']), Query::sum('reading', 'result')],
            [Query::equal('series', ['sunk']), Query::avg('reading', 'result')],
            [Query::sum('reading', 'result'), Query::groupBy(['series'])],
        ];
        if (! $database->getAdapter() instanceof SQLite) {
            $overflows[] = [Query::equal('series', ['spread']), Query::stddevPop('reading', 'result')];
            $overflows[] = [Query::equal('series', ['spread']), Query::varSamp('reading', 'result')];
        }

        foreach ($overflows as $queries) {
            try {
                $database->aggregate($collection, $queries);
                $this->fail('An aggregate that overflows a double is refused');
            } catch (LimitException) {
                $this->addToAssertionCount(1);
            }
        }

        $single = $database->aggregate($collection, [
            Query::equal('series', ['single']),
            Query::sum('reading', 'total'),
            Query::avg('reading', 'mean'),
        ]);
        $this->assertEqualsWithDelta(1e308, $this->numericAttribute($single[0], 'total'), 1e293);
        $this->assertEqualsWithDelta(1e308, $this->numericAttribute($single[0], 'mean'), 1e293);

        $database->deleteCollection($collection);
    }

    public function testStddevPopOfPrice(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'stddev_pop');
        $results = $database->aggregate('stddev_pop', [Query::stddevPop('price', 'result')]);
        $this->assertCount(1, $results);
        $this->assertEqualsWithDelta(406.87456737949, $this->numericAttribute($results[0], 'result'), 0.5);
        $database->deleteCollection('stddev_pop');
    }

    public function testStddevSampOfPrice(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'stddev_samp');
        $results = $database->aggregate('stddev_samp', [Query::stddevSamp('price', 'result')]);
        $this->assertCount(1, $results);
        $this->assertEqualsWithDelta(431.55564852957, $this->numericAttribute($results[0], 'result'), 0.5);
        $database->deleteCollection('stddev_samp');
    }

    public function testVarPopOfPrice(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'var_pop');
        $results = $database->aggregate('var_pop', [Query::varPop('price', 'result')]);
        $this->assertCount(1, $results);
        $this->assertEqualsWithDelta(165546.91358025, $this->numericAttribute($results[0], 'result'), 1.0);
        $database->deleteCollection('var_pop');
    }

    public function testVarSampOfPrice(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'var_samp');
        $results = $database->aggregate('var_samp', [Query::varSamp('price', 'result')]);
        $this->assertCount(1, $results);
        $this->assertEqualsWithDelta(186240.27777778, $this->numericAttribute($results[0], 'result'), 1.0);
        $database->deleteCollection('var_samp');
    }

    public function testBitAndOfIntegerColumn(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'bit_and');
        $results = $database->aggregate('bit_and', [Query::bitAnd('price', 'result')]);
        $this->assertCount(1, $results);
        $this->assertSame(0, $this->intAttribute($results[0], 'result'));
        $database->deleteCollection('bit_and');
    }

    public function testBitOrOfIntegerColumn(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'bit_or');
        $results = $database->aggregate('bit_or', [Query::bitOr('price', 'result')]);
        $this->assertCount(1, $results);
        $this->assertSame(2047, $this->intAttribute($results[0], 'result'));
        $database->deleteCollection('bit_or');
    }

    public function testBitXorOfIntegerColumn(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $this->createProducts($database, 'bit_xor');
        $results = $database->aggregate('bit_xor', [Query::bitXor('price', 'result')]);
        $this->assertCount(1, $results);
        $this->assertSame(1545, $this->intAttribute($results[0], 'result'));
        $database->deleteCollection('bit_xor');
    }

    /**
     * MariaDB and MySQL answer BIT_AND, BIT_OR and BIT_XOR as BIGINT UNSIGNED, so a result with the sign bit set came
     * back as a float past PHP_INT_MAX where PostgreSQL answered the signed integer. Every engine answers the signed
     * 64-bit result; SQLite has no bitwise aggregates and refuses them.
     */
    public function testBitwiseAggregatesAreSigned64BitIntegers(): void
    {
        $database = static::getDatabase();

        $collection = 'agg_bitwise_sign'.$this->getAggSuffix();
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'series', size: 20, required: true),
                Attribute::bigInteger(key: 'amount'),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $rows = [
            ['positive', 10], ['positive', 3],
            ['negative', -5], ['negative', -12],
            ['mixed', 10], ['mixed', -5],
            ['extremes', PHP_INT_MAX], ['extremes', PHP_INT_MIN],
            ['nulls', null], ['nulls', null],
        ];
        foreach ($rows as [$series, $amount]) {
            $database->createDocument($collection, new Document([
                'series' => $series,
                'amount' => $amount,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        $bitwise = [Query::bitAnd('amount', 'all_bits'), Query::bitOr('amount', 'any_bits'), Query::bitXor('amount', 'odd_bits')];

        if ($this->refusesAggregation($database, $collection, $bitwise)) {
            return;
        }

        if ($database->getAdapter() instanceof SQLite) {
            try {
                $database->aggregate($collection, $bitwise);
                $this->fail('SQLite has no bitwise aggregates');
            } catch (QueryException $exception) {
                $this->assertSame('Aggregate bitAnd is not supported by this adapter', $exception->getMessage());
            }
            $database->deleteCollection($collection);

            return;
        }

        $expected = [
            'extremes' => ['all_bits' => 0, 'any_bits' => -1, 'odd_bits' => -1],
            'mixed' => ['all_bits' => 10, 'any_bits' => -5, 'odd_bits' => -15],
            'negative' => ['all_bits' => -16, 'any_bits' => -1, 'odd_bits' => 15],
            'nulls' => ['all_bits' => null, 'any_bits' => null, 'odd_bits' => null],
            'positive' => ['all_bits' => 2, 'any_bits' => 11, 'odd_bits' => 9],
        ];
        foreach ($expected as $series => $results) {
            $rows = $database->aggregate($collection, [Query::equal('series', [$series]), ...$bitwise]);
            $this->assertCount(1, $rows);
            foreach ($results as $alias => $result) {
                $this->assertSame($result, $rows[0][$alias], "{$alias} of the {$series} series");
            }
        }

        $empty = $database->aggregate($collection, [Query::equal('series', ['none']), ...$bitwise]);
        $this->assertSame(['all_bits' => null, 'any_bits' => null, 'odd_bits' => null], $empty[0]);

        $grouped = $database->aggregate($collection, [...$bitwise, Query::groupBy(['series']), Query::orderAsc('series')]);
        $this->assertSame(\array_keys($expected), \array_column($grouped, 'series'));
        foreach ($grouped as $row) {
            $series = $row['series'];
            $this->assertIsString($series);
            foreach ($expected[$series] as $alias => $result) {
                $this->assertSame($result, $row[$alias], "{$alias} of the {$series} group");
            }
        }

        $database->deleteCollection($collection);
    }

    /**
     * MariaDB, MySQL and PostgreSQL sum integers exactly past the range of a 64-bit integer, which came back as an
     * inexact float: two of PHP_INT_MAX summed to 1.8446744073709552E+19. An integer sum that does not fit is refused
     * on every engine, as a sum past the range of a double is, and one that fits is answered exactly.
     */
    public function testIntegerAggregateSumOverflowIsRefused(): void
    {
        $database = static::getDatabase();

        $collection = 'agg_int_overflow'.$this->getAggSuffix();
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'series', size: 20, required: true),
                Attribute::bigInteger(key: 'amount', required: true),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        $rows = [
            ['above', PHP_INT_MAX], ['above', PHP_INT_MAX],
            ['below', PHP_INT_MIN], ['below', -1],
            ['top', PHP_INT_MAX - 1], ['top', 1],
            ['bottom', PHP_INT_MIN + 1], ['bottom', -1],
        ];
        foreach ($rows as [$series, $amount]) {
            $database->createDocument($collection, new Document([
                'series' => $series,
                'amount' => $amount,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        if ($this->refusesAggregation($database, $collection, [Query::sum('amount', 'total')])) {
            return;
        }

        $overflows = [
            [Query::equal('series', ['above']), Query::sum('amount', 'total')],
            [Query::equal('series', ['below']), Query::sum('amount', 'total')],
            [Query::sum('amount', 'total'), Query::groupBy(['series'])],
        ];
        foreach ($overflows as $queries) {
            try {
                $database->aggregate($collection, $queries);
                $this->fail('An integer sum past the range of a 64-bit integer is refused');
            } catch (LimitException) {
                $this->addToAssertionCount(1);
            }
        }

        $top = $database->aggregate($collection, [Query::equal('series', ['top']), Query::sum('amount', 'total')]);
        $this->assertSame(PHP_INT_MAX, $top[0]['total']);
        $bottom = $database->aggregate($collection, [Query::equal('series', ['bottom']), Query::sum('amount', 'total')]);
        $this->assertSame(PHP_INT_MIN, $bottom[0]['total']);

        $grouped = $database->aggregate($collection, [
            Query::equal('series', ['top', 'bottom']),
            Query::sum('amount', 'total'),
            Query::groupBy(['series']),
            Query::orderAsc('series'),
        ]);
        $this->assertSame([['total' => PHP_INT_MIN, 'series' => 'bottom'], ['total' => PHP_INT_MAX, 'series' => 'top']], $grouped);

        $database->deleteCollection($collection);
    }

    /**
     * An adapter without aggregations refuses the queries as an invalid query, and the collection is dropped.
     *
     * @param  array<Query>  $queries
     */
    private function refusesAggregation(Database $database, string $collection, array $queries): bool
    {
        if ($database->getAdapter()->supports(Capability::Aggregations)) {
            return false;
        }

        try {
            $database->aggregate($collection, $queries);
            $this->fail('An adapter without aggregations refuses an aggregate');
        } catch (QueryException) {
            $this->addToAssertionCount(1);
        }
        $database->deleteCollection($collection);

        return true;
    }

    private function assertRejectedAsQueryShape(callable $call, string $message): void
    {
        $error = null;
        try {
            $call();
        } catch (Throwable $caught) {
            $error = $caught;
        }

        $this->assertInstanceOf(QueryException::class, $error, $error === null ? 'the query shape was accepted' : $error::class.': '.$error->getMessage());
        $this->assertSame($message, $error->getMessage());
    }

    public function testJoinCountIsCappedAtEight(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'join_cap';
        if ($database->collectionExists($collection)) {
            $database->deleteCollection($collection);
        }
        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'label', size: 20, required: true));
        $database->createDocument($collection, new Document([
            'label' => 'only',
            '$permissions' => [Permission::read(Role::any())],
        ]));

        $joins = fn (int $count): array => \array_map(fn (int $index): Query => Query::crossJoin($collection, 'joined'.$index), \range(1, $count));

        $this->assertCount(1, $database->find($collection, $joins(8)));
        $this->assertSame(1, $database->count($collection, $joins(8)));

        $this->assertRejectedAsQueryShape(fn () => $database->find($collection, $joins(9)), 'Too many joins: at most 8 are allowed');
        $this->assertRejectedAsQueryShape(fn () => $database->find($collection, [...$joins(62), Query::limit(1)]), 'Too many joins: at most 8 are allowed');
        $this->assertRejectedAsQueryShape(fn () => $database->count($collection, $joins(9)), 'Too many joins: at most 8 are allowed');

        $database->deleteCollection($collection);
    }

    public function testHavingConditionsFollowTheFilterRules(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'having_filter_rules';
        $this->createProducts($database, $collection);

        $rejected = [
            'Searching by attribute "name" requires a fulltext index.' => [Query::count('*', 'rows'), Query::groupBy(['name']), Query::having([Query::search('name', 'Laptop')])],
            'Invalid query: Having can only compare an aggregate alias or a groupBy attribute: no_such_attribute' => [Query::sum('price', 'total'), Query::groupBy(['category']), Query::having([Query::equal('no_such_attribute', ['x'])])],
            'Invalid query: Having can only compare an aggregate alias or a groupBy attribute: name' => [Query::sum('price', 'total'), Query::groupBy(['category']), Query::having([Query::equal('name', ['Laptop'])])],
            'Invalid query: Query value is invalid for aggregate alias "total"' => [Query::sum('price', 'total'), Query::groupBy(['category']), Query::having([Query::greaterThan('total', 'abc')])],
            'Invalid query: Query value is invalid for attribute "name"' => [Query::max('name', 'last'), Query::groupBy(['category']), Query::having([Query::greaterThan('last', 5)])],
        ];
        foreach ($rejected as $message => $queries) {
            $this->assertRejectedAsQueryShape(fn () => $database->aggregate($collection, $queries), $message);
        }

        $results = $database->aggregate($collection, [
            Query::sum('price', 'total'),
            Query::groupBy(['category']),
            Query::having([
                Query::greaterThan('total', 100),
                Query::equal('category', ['electronics', 'books']),
            ]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('electronics', $results[0]['category']);
        $this->assertSame(2500, $this->intAttribute($results[0], 'total'));

        $database->deleteCollection($collection);
    }

    public function testNumericAggregatesRejectAttributesThatAreNotNumbers(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'numeric_aggregate_operands';
        $this->createProducts($database, $collection);

        $rejected = [
            'sum' => Query::sum('category', 'result'),
            'avg' => Query::avg('name', 'result'),
            'stddev' => Query::stddev('category', 'result'),
            'variance' => Query::variance('category', 'result'),
            'bitAnd' => Query::bitAnd('name', 'result'),
            'bitOr' => Query::bitOr('category', 'result'),
        ];
        foreach ($rejected as $method => $query) {
            $this->assertRejectedAsQueryShape(
                fn () => $database->aggregate($collection, [$query]),
                'Invalid query: Aggregate '.$method.' requires a numeric attribute that is not an array: '.$query->getAttribute(),
            );
        }

        $this->assertRejectedAsQueryShape(
            fn () => $database->aggregate($collection, [Query::bitXor('rating', 'result')]),
            'Invalid query: Aggregate bitXor requires an integer attribute that is not an array: rating',
        );

        $results = $database->aggregate($collection, [Query::min('category', 'first'), Query::max('name', 'last'), Query::countDistinct('category', 'categories')]);
        $this->assertSame('books', $results[0]['first']);
        $this->assertSame('Textbook', $results[0]['last']);
        $this->assertSame(3, $this->intAttribute($results[0], 'categories'));

        $database->deleteCollection($collection);
    }

    /**
     * `$permissions` is stored as a JSON list, so min() and max() of it compared the encoded text and answered `[]`,
     * where they refuse an array attribute. Each aggregate treats it as the array attribute it is: min(), max() and the
     * numeric aggregates are refused, count() and countDistinct() count it.
     */
    public function testPermissionsAreAggregatedAsAnArrayAttribute(): void
    {
        $database = static::getDatabase();
        $collection = 'agg_permissions'.$this->getAggSuffix();
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [Attribute::string(key: 'tags', size: 20, array: true)],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
            documentSecurity: true,
        ));
        foreach ([[Role::any()], [Role::any()], [Role::any(), Role::users()]] as $roles) {
            $database->createDocument($collection, new Document([
                'tags' => ['a'],
                '$permissions' => \array_map(static fn (Role $role): string => Permission::read($role), $roles),
            ]));
        }

        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            foreach ([Query::min('$permissions', 'result'), Query::max('$permissions', 'result'), Query::count('$permissions', 'rows')] as $query) {
                try {
                    $database->aggregate($collection, [$query]);
                    $this->fail('An adapter without aggregations refuses an aggregate');
                } catch (QueryException) {
                    $this->addToAssertionCount(1);
                }
            }
            $database->deleteCollection($collection);

            return;
        }

        foreach (['tags', '$permissions'] as $attribute) {
            foreach (['min' => Query::min($attribute, 'result'), 'max' => Query::max($attribute, 'result')] as $method => $query) {
                $this->assertRejectedAsQueryShape(
                    fn () => $database->aggregate($collection, [$query]),
                    'Invalid query: Aggregate '.$method.' requires an attribute whose values are ordered, not an array, object, boolean, spatial or vector one: '.$attribute,
                );
            }
            foreach (['sum' => Query::sum($attribute, 'result'), 'avg' => Query::avg($attribute, 'result')] as $method => $query) {
                $this->assertRejectedAsQueryShape(
                    fn () => $database->aggregate($collection, [$query]),
                    'Invalid query: Aggregate '.$method.' requires a numeric attribute that is not an array: '.$attribute,
                );
            }
        }

        $joined = [Query::join($collection, 'other', [Query::on('$id', '$id')])];
        $this->assertRejectedAsQueryShape(
            fn () => $database->aggregate($collection, [...$joined, Query::max('other.$permissions', 'result')]),
            'Invalid query: Aggregate max requires an attribute whose values are ordered, not an array, object, boolean, spatial or vector one: other.$permissions',
        );

        $counts = $database->aggregate($collection, [Query::count('$permissions', 'rows'), Query::countDistinct('$permissions', 'sets')]);
        $this->assertSame([['rows' => 3, 'sets' => 2]], $counts);

        $database->deleteCollection($collection);
    }

    public function testEmptySetAggregatesAreZeroForCountsAndNullOtherwise(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'empty_set_aggregates';
        $this->createProducts($database, $collection);

        $others = [
            'total' => Query::sum('price', 'total'),
            'mean' => Query::avg('price', 'mean'),
            'least' => Query::min('price', 'least'),
            'most' => Query::max('price', 'most'),
        ];
        if (! $database->getAdapter() instanceof SQLite) {
            $others += [
                'spread' => Query::stddev('price', 'spread'),
                'spread_population' => Query::stddevPop('price', 'spread_population'),
                'spread_sample' => Query::stddevSamp('price', 'spread_sample'),
                'variance' => Query::variance('price', 'variance'),
                'variance_population' => Query::varPop('price', 'variance_population'),
                'variance_sample' => Query::varSamp('price', 'variance_sample'),
                'all_bits' => Query::bitAnd('price', 'all_bits'),
                'any_bits' => Query::bitOr('price', 'any_bits'),
                'odd_bits' => Query::bitXor('price', 'odd_bits'),
            ];
        }

        $results = $database->aggregate($collection, [
            Query::equal('category', ['nonexistent']),
            Query::count('*', 'rows'),
            Query::countDistinct('category', 'categories'),
            ...\array_values($others),
        ]);

        $this->assertCount(1, $results);
        $this->assertSame(0, $this->intAttribute($results[0], 'rows'));
        $this->assertSame(0, $this->intAttribute($results[0], 'categories'));
        foreach (\array_keys($others) as $alias) {
            $this->assertArrayHasKey($alias, $results[0], $alias.' must be returned');
            $this->assertNull($results[0][$alias], $alias.' over no rows must be null, got '.\var_export($results[0][$alias], true));
        }

        $expected = ['rows', 'categories', ...\array_keys($others)];
        $returned = \array_keys($results[0]);
        \sort($expected);
        \sort($returned);
        $this->assertSame($expected, $returned, 'only the requested aliases may be returned');

        $database->deleteCollection($collection);
    }

    public function testBitwiseAggregatesOfOnlyNullValuesAreNull(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations) || $database->getAdapter() instanceof SQLite) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'null_bitwise_inputs';
        if ($database->collectionExists($collection)) {
            $database->deleteCollection($collection);
        }
        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'kind', size: 20, required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'flags', required: false));

        foreach ([['empty', null], ['empty', null], ['set', 6], ['set', 3]] as [$kind, $flags]) {
            $database->createDocument($collection, new Document([
                'kind' => $kind,
                'flags' => $flags,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        $bitwise = [Query::bitAnd('flags', 'all_bits'), Query::bitOr('flags', 'any_bits'), Query::bitXor('flags', 'odd_bits')];

        $ungrouped = $database->aggregate($collection, [Query::equal('kind', ['empty']), ...$bitwise]);
        $this->assertCount(1, $ungrouped);
        foreach (['all_bits', 'any_bits', 'odd_bits'] as $alias) {
            $this->assertNull($ungrouped[0][$alias], $alias.' of only null values must be null, got '.\var_export($ungrouped[0][$alias], true));
        }

        $grouped = $database->aggregate($collection, [...$bitwise, Query::groupBy(['kind']), Query::orderAsc('kind')]);
        $this->assertCount(2, $grouped);
        $this->assertSame('empty', $grouped[0]['kind']);
        foreach (['all_bits', 'any_bits', 'odd_bits'] as $alias) {
            $this->assertNull($grouped[0][$alias], $alias.' of a group of null values must be null');
        }
        $this->assertSame('set', $grouped[1]['kind']);
        $this->assertSame(2, $this->intAttribute($grouped[1], 'all_bits'));
        $this->assertSame(7, $this->intAttribute($grouped[1], 'any_bits'));
        $this->assertSame(5, $this->intAttribute($grouped[1], 'odd_bits'));

        $database->deleteCollection($collection);
    }

    public function testUnknownColumnsAreAttributeNotFound(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations) || $this->engineIs(SQLite::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'unknown_column';
        $this->createScores($database, $collection);

        $this->assertAttributeNotFound(fn () => $database->skipValidation(
            fn () => $database->find($collection, [Query::equal('no_such_attribute', ['x'])]),
        ));

        $this->deleteColumn($collection, 'score');
        $this->assertAttributeNotFound(fn () => $database->find($collection, [Query::greaterThan('score', 1)]));

        $database->deleteCollection($collection);
    }

    public function testSearchWithoutAFulltextIndexIsAnInvalidQuery(): void
    {
        $database = static::getDatabase();
        if (! $this->engineIs(MariaDB::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'search_unindexed';
        $this->createScores($database, $collection);

        $search = [Query::search('name', 'alpha')];
        $this->assertRejectedAsQueryShape(
            fn () => $database->find($collection, $search),
            'Searching by attribute "name" requires a fulltext index.',
        );
        $this->assertRejectedAsQueryShape(
            fn () => $database->skipValidation(fn () => $database->find($collection, $search)),
            'Searching requires a fulltext index on the searched attributes',
        );

        $database->deleteCollection($collection);
    }

    public function testMoreTablesThanTheEngineCanJoinIsAnInvalidQuery(): void
    {
        $database = static::getDatabase();
        if (! $this->engineIs(MariaDB::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'join_tables';
        $this->createScores($database, $collection);

        $joins = \array_map(fn (int $index): Query => Query::crossJoin($collection, 'joined'.$index), \range(1, 61));
        $this->assertRejectedAsQueryShape(
            fn () => $database->find($collection, $joins),
            'Too many joins: at most 8 are allowed',
        );
        $this->assertRejectedAsQueryShape(
            fn () => $database->skipValidation(fn () => $database->find($collection, [...$joins, Query::limit(1)])),
            'Too many joins: at most 8 are allowed',
        );

        $database->deleteCollection($collection);
    }

    public function testAggregateAliasesAreLimitedToSixtyThreeCharacters(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'alias_length';
        $this->createProducts($database, $collection);

        $longest = \str_repeat('a', 63);
        $tooLong = \str_repeat('a', 64);

        $this->assertRejectedAsQueryShape(
            fn () => $database->aggregate($collection, [Query::sum('price', $tooLong)]),
            'Invalid query: Aggregate alias is too long: at most 63 characters are allowed',
        );
        $this->assertRejectedAsQueryShape(
            fn () => $database->aggregate($collection, [Query::count('*', $tooLong), Query::groupBy(['category'])]),
            'Invalid query: Aggregate alias is too long: at most 63 characters are allowed',
        );

        $total = $database->aggregate($collection, [Query::sum('price', $longest)]);
        $this->assertCount(1, $total);
        $this->assertSame([$longest], \array_keys($total[0]));
        $this->assertSame(2785, $this->intAttribute($total[0], $longest));

        if ($this->supportsBitwiseAggregates()) {
            $grouped = $database->aggregate($collection, [Query::bitOr('price', $longest), Query::groupBy(['category']), Query::orderAsc('category')]);
            $this->assertSame(
                [['books', 63], ['clothing', 126], ['electronics', 2036]],
                \array_map(fn (array $row): array => [$row['category'], $this->intAttribute($row, $longest)], $grouped),
            );

            $none = $database->aggregate($collection, [Query::equal('category', ['nonexistent']), Query::bitAnd('price', $longest)]);
            $this->assertCount(1, $none);
            $this->assertSame([$longest], \array_keys($none[0]));
            $this->assertNull($none[0][$longest]);
        }

        $database->deleteCollection($collection);
    }

    public function testDistinctOrderedByAnUnselectedAttributeIsRejectedWhereTheEngineRefusesIt(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'distinct_order';
        $this->createScores($database, $collection);

        $queries = [Query::distinct(), Query::select(['name']), Query::orderAsc('score')];

        if ($this->engineIs(Postgres::class, MySQL::class)) {
            $this->assertRejectedAsQueryShape(
                fn () => $database->find($collection, $queries),
                'A distinct() query can only be ordered by a selected attribute on this database',
            );
        } else {
            $this->assertSame(['beta', 'gamma', 'alpha'], $this->namesOf($database->find($collection, $queries)));
        }

        $this->assertSame(
            ['beta', 'gamma', 'alpha'],
            $this->namesOf($database->find($collection, [Query::distinct(), Query::select(['name', 'score']), Query::orderAsc('score')])),
        );

        $database->deleteCollection($collection);
    }

    private function createScores(Database $database, string $collection): void
    {
        if ($database->collectionExists($collection)) {
            $database->deleteCollection($collection);
        }

        $database->createCollection(Collection::create(id: $collection, permissions: [Permission::create(Role::any()), Permission::read(Role::any())]));
        $database->createAttribute($collection, Attribute::string(key: 'name', size: 20, required: true));
        $database->createAttribute($collection, Attribute::integer(key: 'score', required: true));

        foreach ([['alpha', 3], ['alpha', 3], ['beta', 1], ['gamma', 2]] as [$name, $score]) {
            $database->createDocument($collection, new Document([
                'name' => $name,
                'score' => $score,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }
    }

    private function assertAttributeNotFound(callable $call): void
    {
        $error = null;
        try {
            $call();
        } catch (Throwable $caught) {
            $error = $caught;
        }

        $this->assertInstanceOf(NotFoundException::class, $error, $error === null ? 'the unknown column was accepted' : $error::class.': '.$error->getMessage());
        $this->assertSame('Attribute not found', $error->getMessage());
    }

    /**
     * @param  array<Document>  $rows
     * @return list<mixed>
     */
    private function namesOf(array $rows): array
    {
        return \array_values(\array_map(fn (Document $row): mixed => $row->getAttribute('name'), $rows));
    }

    public function testMainAttributeAggregatedUnderItsOwnNameOverAJoinIsReadFromTheMainTable(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Joins) || ! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $main = 'own_name_main';
        $joined = 'own_name_joined';
        $this->cleanupAggCollections($database, [$main, $joined]);
        foreach ([$main, $joined] as $collection) {
            $database->createCollection(Collection::create(
                id: $collection,
                attributes: [Attribute::string(key: 'link', size: 16, required: true), Attribute::integer(key: 'score', required: true)],
                permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
            ));
        }
        foreach ([[$main, '1', 10], [$main, '2', 20], [$joined, '1', 1], [$joined, '3', 3]] as [$collection, $link, $score]) {
            $database->createDocument($collection, new Document([
                'link' => $link,
                'score' => $score,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        foreach ([
            'inner join' => [Query::join($joined, 'other', [Query::on('link', 'link')]), 10, 1],
            'left join' => [Query::leftJoin($joined, 'other', [Query::on('link', 'link')]), 30, 2],
            'right join' => [Query::rightJoin($joined, 'other', [Query::on('link', 'link')]), 10, 2],
            'full outer join' => [Query::fullOuterJoin($joined, 'other', [Query::on('link', 'link')]), 30, 3],
        ] as $type => [$join, $total, $rows]) {
            $own = $database->aggregate($main, [$join, Query::sum('score', 'score')]);
            $this->assertCount(1, $own, $type);
            $this->assertSame($total, $this->intAttribute($own[0], 'score'), $type);

            $other = $database->aggregate($main, [$join, Query::sum('score', 'total'), Query::count('*', 'score')]);
            $this->assertCount(1, $other, $type);
            $this->assertSame($total, $this->intAttribute($other[0], 'total'), $type);
            $this->assertSame($rows, $this->intAttribute($other[0], 'score'), $type);
        }

        $this->cleanupAggCollections($database, [$main, $joined]);
    }

    public function testAggregateAliasNamingAnotherResultColumnIsAnInvalidQuery(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'alias_result_columns';
        $this->createProducts($database, $collection);

        foreach ([
            'Invalid query: Aggregate alias "category" is the name the groupBy attribute "category" is returned under' => [Query::count('*', 'category'), Query::groupBy(['category'])],
            'Invalid query: Aggregate alias "total" is given to more than one aggregate' => [Query::count('*', 'total'), Query::sum('price', 'total')],
        ] as $message => $queries) {
            $this->assertRejectedAsQueryShape(fn () => $database->aggregate($collection, $queries), $message);
        }

        $results = $database->aggregate($collection, [Query::count('*', 'products'), Query::sum('price', 'total'), Query::groupBy(['category']), Query::orderAsc('category')]);
        $this->assertSame(['books', 'clothing', 'electronics'], \array_map(fn (array $row): mixed => $row['category'], $results));
        $this->assertSame([3, 3, 3], \array_map(fn (array $row): int => $this->intAttribute($row, 'products'), $results));
        $this->assertSame([85, 200, 2500], \array_map(fn (array $row): int => $this->intAttribute($row, 'total'), $results));

        $database->deleteCollection($collection);
    }

    public function testBitwiseAggregateUnderALongAliasLeavesAnotherAggregateItsValue(): void
    {
        $database = static::getDatabase();
        if (! $this->supportsBitwiseAggregates()) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'long_bitwise_alias';
        $this->createProducts($database, $collection);
        $alias = \str_repeat('b', 60);
        $prefix = \substr($alias, 0, 55);

        $results = $database->aggregate($collection, [
            Query::equal('category', ['nonexistent']),
            Query::bitAnd('price', $alias),
            Query::count('*', $prefix),
        ]);

        $this->assertCount(1, $results);
        $this->assertNull($results[0][$alias], 'a bitwise aggregate over no rows is null');
        $this->assertSame(0, $this->intAttribute($results[0], $prefix), 'an aggregate named like the start of the bitwise alias keeps its value');

        $database->deleteCollection($collection);
    }

    public function testSelectNextToAnAggregateMustNameAGroupedAttribute(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_select_ungrouped';
        $this->createProducts($database, $collection);

        foreach ([
            ['name', [Query::count('*', 'total'), Query::select(['name'])]],
            ['$id', [Query::sum('price', 'total'), Query::select(['$id'])]],
            ['$collection', [Query::count('*', 'total'), Query::select(['$collection'])]],
            ['name', [Query::count('*', 'total'), Query::groupBy(['category']), Query::select(['category', 'name'])]],
            ['name', [Query::groupBy(['category']), Query::select(['name'])]],
        ] as [$attribute, $queries]) {
            $this->assertRejectedAsQueryShape(fn () => $database->aggregate($collection, $queries), $this->ungroupedSelectMessage($attribute));
        }

        if ($database->getAdapter()->supports(Capability::Joins)) {
            $orders = 'agg_select_ungrouped_orders';
            $this->createOrders($database, $orders);
            $product = Query::join($collection, 'product', [Query::on('product_uid', '$id')]);

            foreach ([
                ['product.name', [$product, Query::count('*', 'total'), Query::groupBy(['status']), Query::select(['product.name'])]],
                ['status', [$product, Query::count('*', 'total'), Query::groupBy(['product.category']), Query::select(['status'])]],
                ['product.*', [$product, Query::count('*', 'total'), Query::select(['product.*'])]],
            ] as [$attribute, $queries]) {
                $this->assertRejectedAsQueryShape(fn () => $database->aggregate($orders, $queries), $this->ungroupedSelectMessage($attribute));
            }

            $database->deleteCollection($orders);
        }

        $database->deleteCollection($collection);
    }

    public function testWildcardSelectNextToAnAggregateReturnsOnlyTheAggregates(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_select_wildcard';
        $this->createProducts($database, $collection);

        $totals = $database->aggregate($collection, [Query::count('*', 'total'), Query::sum('price', 'revenue'), Query::select(['*'])]);
        $this->assertCount(1, $totals);
        $this->assertSame(['revenue', 'total'], $this->sortedAttributeNames($totals[0]));
        $this->assertSame(9, $this->intAttribute($totals[0], 'total'));
        $this->assertSame(2785, $this->intAttribute($totals[0], 'revenue'));

        $groups = $database->aggregate($collection, [Query::count('*', 'total'), Query::groupBy(['category']), Query::select(['*']), Query::orderAsc('category')]);
        $this->assertSame(['books', 'clothing', 'electronics'], \array_map(fn (array $group): mixed => $group['category'], $groups));
        foreach ($groups as $group) {
            $this->assertSame(['category', 'total'], $this->sortedAttributeNames($group));
            $this->assertSame(3, $this->intAttribute($group, 'total'));
        }

        $database->deleteCollection($collection);
    }

    public function testRelationshipWildcardsNextToAnAggregateAddNothingToTheRows(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations) || ! $adapter->hasFeature(Feature\Relationships::class)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $customers = 'agg_select_rel_customers';
        $accounts = 'agg_select_rel_accounts';
        $regions = 'agg_select_rel_regions';
        $this->cleanupAggCollections($database, [$customers, $accounts, $regions]);

        $permissions = [Permission::create(Role::any()), Permission::read(Role::any())];
        $database->createCollection(Collection::create(id: $regions, attributes: [Attribute::string(key: 'code', size: 16, required: true)], permissions: $permissions));
        $database->createCollection(Collection::create(id: $accounts, attributes: [Attribute::string(key: 'plan', size: 16, required: true)], permissions: $permissions));
        $database->createCollection(Collection::create(id: $customers, attributes: [Attribute::string(key: 'status', size: 16, required: true)], permissions: $permissions));
        $database->createRelationship($customers, Relationship::oneToOne(relatedCollection: $accounts, key: 'account', twoWayKey: 'customer'));
        $database->createRelationship($accounts, Relationship::manyToOne(relatedCollection: $regions, key: 'region', twoWayKey: 'accounts'));

        $read = [Permission::read(Role::any())];
        $linkable = [Permission::read(Role::any()), Permission::update(Role::any())];
        $database->createDocument($regions, new Document(['$id' => 'eu', 'code' => 'eu', '$permissions' => $linkable]));
        $database->createDocument($accounts, new Document(['$id' => 'pro', 'plan' => 'pro', 'region' => 'eu', '$permissions' => $linkable]));
        $database->createDocument($customers, new Document(['$id' => 'c1', 'status' => 'active', 'account' => 'pro', '$permissions' => $read]));
        $database->createDocument($customers, new Document(['$id' => 'c2', 'status' => 'active', '$permissions' => $read]));
        $database->createDocument($customers, new Document(['$id' => 'c3', 'status' => 'closed', '$permissions' => $read]));

        foreach ([['*', 'account.*'], ['*', 'account.*', 'account.region.*']] as $selects) {
            $totals = $database->aggregate($customers, [Query::count('*', 'total'), Query::select($selects)]);
            $this->assertCount(1, $totals);
            $this->assertSame(['total'], $this->sortedAttributeNames($totals[0]));
            $this->assertSame(3, $this->intAttribute($totals[0], 'total'));

            $groups = $database->aggregate($customers, [Query::count('*', 'total'), Query::groupBy(['status']), Query::select($selects), Query::orderAsc('status')]);
            $this->assertSame(['active', 'closed'], \array_map(fn (array $group): mixed => $group['status'], $groups));
            $this->assertSame([2, 1], \array_map(fn (array $group): int => $this->intAttribute($group, 'total'), $groups));
            $this->assertSame(['status', 'total'], $this->sortedAttributeNames($groups[0]));

            if ($adapter->supports(Capability::Joins)) {
                $joined = $database->aggregate($customers, [Query::fullOuterJoin($accounts, 'owned', [Query::on('account', '$id')]), Query::count('*', 'total'), Query::select($selects)]);
                $this->assertCount(1, $joined);
                $this->assertSame(['total'], $this->sortedAttributeNames($joined[0]));
                $this->assertSame(3, $this->intAttribute($joined[0], 'total'));
            }
        }

        $this->cleanupAggCollections($database, [$customers, $accounts, $regions]);
    }

    public function testGroupedSelectReturnsEachGroupOnceWithItsAggregate(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_select_grouped';
        $this->createProducts($database, $collection);

        foreach ([['category'], ['*', 'category']] as $selects) {
            $groups = $database->aggregate($collection, [Query::count('*', 'total'), Query::groupBy(['category']), Query::select($selects), Query::orderAsc('category')]);
            $this->assertSame(['books', 'clothing', 'electronics'], \array_map(fn (array $group): mixed => $group['category'], $groups));
            foreach ($groups as $group) {
                $this->assertSame(['category', 'total'], $this->sortedAttributeNames($group));
                $this->assertSame(3, $this->intAttribute($group, 'total'));
            }
        }

        $categories = $database->aggregate($collection, [Query::groupBy(['category']), Query::select(['category']), Query::orderAsc('category')]);
        $this->assertSame(
            [['category' => 'books'], ['category' => 'clothing'], ['category' => 'electronics']],
            $categories,
        );

        if ($database->getAdapter()->supports(Capability::Joins)) {
            $orders = 'agg_select_grouped_orders';
            $this->createOrders($database, $orders);

            foreach ([
                'inner join' => [Query::join($collection, 'product', [Query::on('product_uid', '$id')]), [2, 3, 5]],
                'full outer join' => [Query::fullOuterJoin($collection, 'product', [Query::on('product_uid', '$id')]), [3, 3, 5]],
            ] as $type => [$product, $totals]) {
                $groups = $database->aggregate($orders, [$product, Query::count('*', 'total'), Query::groupBy(['product.category']), Query::select(['product.category']), Query::orderAsc('product.category')]);
                $this->assertSame(['books', 'clothing', 'electronics'], \array_map(fn (array $group): mixed => $group['product.category'], $groups), $type);
                $this->assertSame($totals, \array_map(fn (array $group): int => $this->intAttribute($group, 'total'), $groups), $type);
                $this->assertSame(['product.category', 'total'], $this->sortedAttributeNames($groups[0]), $type);
            }

            $database->deleteCollection($orders);
        }

        $database->deleteCollection($collection);
    }

    private function ungroupedSelectMessage(string $attribute): string
    {
        return 'Invalid query: Cannot select "'.$attribute.'": an aggregation query can only select the attributes it groups by';
    }

    /**
     * @param  Document|array<string, mixed>  $row
     * @return list<string>
     */
    private function sortedAttributeNames(Document|array $row): array
    {
        $names = \array_map(strval(...), \array_keys($row instanceof Document ? $row->getArrayCopy() : $row));
        \sort($names);

        return $names;
    }

    public function testAggregateNextToASearchWithoutAnOrderCountsTheMatches(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations) || ! $adapter->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_search_relevance';
        $this->createProducts($database, $collection);
        $this->createSearchMatches($database, $collection, ['sleeve' => ['Laptop Sleeve', 'clothing']]);

        $totals = $database->aggregate($collection, [Query::count('*', 'total'), Query::search('name', 'Laptop')]);
        $this->assertSame([['total']], \array_map($this->sortedAttributeNames(...), $totals));
        $this->assertSame(2, $this->intAttribute($totals[0], 'total'));

        $groups = $database->aggregate($collection, [Query::count('*', 'total'), Query::groupBy(['category']), Query::search('name', 'Laptop')]);
        $this->assertSame([['category', 'total'], ['category', 'total']], \array_map($this->sortedAttributeNames(...), $groups));
        $this->assertSame(['clothing' => 1, 'electronics' => 1], $this->totalsByCategory($groups));

        $categories = $database->aggregate($collection, [Query::groupBy(['category']), Query::search('name', 'Laptop')]);
        $this->assertSame([['category'], ['category']], \array_map($this->sortedAttributeNames(...), $categories));
        $names = \array_map(fn (array $group): mixed => $group['category'], $categories);
        \sort($names);
        $this->assertSame(['clothing', 'electronics'], $names);

        $database->deleteCollection($collection);
    }

    public function testAggregateNextToAVectorQueryWithoutAnOrderCountsTheMatches(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations) || ! $adapter->supports(Capability::IndexFulltext) || ! $adapter->supports(Capability::Vectors)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_vector_distance';
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'name', size: 100, required: true),
                Attribute::string(key: 'category', size: 50, required: true),
                Attribute::vector(key: 'embedding', dimensions: 3, required: true),
            ],
            indexes: [Index::fulltext(key: 'name_search', attributes: ['name'])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([
            ['Laptop', 'electronics', [1.0, 0.0, 0.0]],
            ['Laptop Sleeve', 'clothing', [0.0, 1.0, 0.0]],
            ['Phone', 'electronics', [0.0, 0.0, 1.0]],
        ] as [$name, $category, $embedding]) {
            $database->createDocument($collection, new Document([
                'name' => $name,
                'category' => $category,
                'embedding' => $embedding,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        $totals = $database->aggregate($collection, [Query::count('*', 'total'), Query::vectorCosine('embedding', [1.0, 0.0, 0.0])]);
        $this->assertSame([['total']], \array_map($this->sortedAttributeNames(...), $totals));
        $this->assertSame(3, $this->intAttribute($totals[0], 'total'));

        $groups = $database->aggregate($collection, [Query::count('*', 'total'), Query::groupBy(['category']), Query::vectorCosine('embedding', [1.0, 0.0, 0.0])]);
        $this->assertSame([['category', 'total'], ['category', 'total']], \array_map($this->sortedAttributeNames(...), $groups));
        $this->assertSame(['clothing' => 1, 'electronics' => 2], $this->totalsByCategory($groups));

        $matches = $database->aggregate($collection, [Query::count('*', 'total'), Query::search('name', 'Laptop'), Query::vectorCosine('embedding', [1.0, 0.0, 0.0])]);
        $this->assertSame([['total']], \array_map($this->sortedAttributeNames(...), $matches));
        $this->assertSame(2, $this->intAttribute($matches[0], 'total'));

        $database->deleteCollection($collection);
    }

    /**
     * @param  list<array<string, mixed>>  $groups
     * @return array<string, int>
     */
    private function totalsByCategory(array $groups): array
    {
        $totals = [];
        foreach ($groups as $group) {
            $category = $group['category'] ?? null;
            $this->assertIsString($category);
            $totals[$category] = $this->intAttribute($group, 'total');
        }
        \ksort($totals);

        return $totals;
    }

    public function testDistinctNextToASearchReturnsEachSelectionOnce(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations) || ! $adapter->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'distinct_search_relevance';
        $this->createProducts($database, $collection);
        $this->createSearchMatches($database, $collection, ['dock' => ['Laptop Laptop Dock', 'electronics'], 'sleeve' => ['Laptop Sleeve', 'clothing']]);

        $unordered = $database->find($collection, [Query::distinct(), Query::select(['category']), Query::search('name', 'Laptop')]);
        $categories = $this->categoriesOf($unordered);
        \sort($categories);
        $this->assertSame(['clothing', 'electronics'], $categories);

        $ascending = $database->find($collection, [Query::distinct(), Query::select(['category']), Query::search('name', 'Laptop'), Query::orderAsc('category')]);
        $this->assertSame(['clothing', 'electronics'], $this->categoriesOf($ascending));

        $descending = $database->find($collection, [Query::distinct(), Query::select(['category']), Query::search('name', 'Laptop'), Query::orderDesc('category')]);
        $this->assertSame(['electronics', 'clothing'], $this->categoriesOf($descending));

        foreach ([...$unordered, ...$ascending, ...$descending] as $row) {
            $this->assertArrayNotHasKey('_relevance', $row->getArrayCopy());
        }

        $database->deleteCollection($collection);
    }

    public function testDistinctNextToAVectorQueryReturnsEachSelectionOnce(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::Aggregations) || ! $adapter->supports(Capability::IndexFulltext) || ! $adapter->supports(Capability::Vectors)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'distinct_vector_distance';
        $this->createEmbeddedProducts($database, $collection);

        $unordered = $database->find($collection, [Query::distinct(), Query::select(['category']), Query::vectorCosine('embedding', [1.0, 0.0, 0.0])]);
        $categories = $this->categoriesOf($unordered);
        \sort($categories);
        $this->assertSame(['books', 'clothing', 'electronics'], $categories);
        foreach ($unordered as $row) {
            $this->assertArrayNotHasKey(Document::DISTANCE, $row->getArrayCopy());
        }

        $this->assertSame(
            ['books', 'clothing', 'electronics'],
            $this->categoriesOf($database->find($collection, [Query::distinct(), Query::select(['category']), Query::vectorCosine('embedding', [1.0, 0.0, 0.0]), Query::orderAsc('category')])),
        );
        $this->assertSame(
            ['electronics', 'clothing', 'books'],
            $this->categoriesOf($database->find($collection, [Query::distinct(), Query::select(['category']), Query::vectorCosine('embedding', [1.0, 0.0, 0.0]), Query::orderDesc('category')])),
        );

        $matches = $database->find($collection, [Query::distinct(), Query::select(['category']), Query::search('name', 'Laptop'), Query::vectorCosine('embedding', [1.0, 0.0, 0.0]), Query::orderAsc('category')]);
        $this->assertSame(['clothing', 'electronics'], $this->categoriesOf($matches));
        foreach ($matches as $row) {
            $this->assertArrayNotHasKey('_relevance', $row->getArrayCopy());
            $this->assertArrayNotHasKey(Document::DISTANCE, $row->getArrayCopy());
        }

        $sleeve = $database->getDocument($collection, 'sleeve');
        $nearest = $database->find($collection, [Query::vectorCosine('embedding', [0.0, 0.0, 1.0]), Query::limit(1)]);
        $this->assertSame(['sleeve'], $this->idsOf($nearest));
        $this->assertIsFloat($nearest[0]->getAttribute(Document::DISTANCE));

        foreach (['a cursor without a distance' => $sleeve, 'a cursor with a distance' => $nearest[0]] as $case => $cursor) {
            $this->assertSame(
                ['electronics'],
                $this->categoriesOf($database->find($collection, [Query::distinct(), Query::select(['category']), Query::vectorCosine('embedding', [1.0, 0.0, 0.0]), Query::orderAsc('category'), Query::cursorAfter($cursor)])),
                $case,
            );
        }

        $database->deleteCollection($collection);
    }

    public function testRowsNextToAVectorQueryAreOrderedByDistance(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::IndexFulltext) || ! $adapter->supports(Capability::Vectors)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'vector_row_distance';
        $this->createEmbeddedProducts($database, $collection);

        $selected = $database->find($collection, [Query::select(['category']), Query::vectorCosine('embedding', [0.0, 1.0, 0.5])]);
        $this->assertSame(['electronics', 'books', 'clothing', 'electronics'], $this->categoriesOf($selected));

        $matches = $database->find($collection, [Query::search('name', 'Laptop'), Query::vectorCosine('embedding', [0.0, 0.5, 1.0])]);
        $this->assertSame(['sleeve', 'dock', 'laptop'], $this->idsOf($matches));

        $distances = [];
        foreach ($matches as $row) {
            $this->assertArrayNotHasKey('_relevance', $row->getArrayCopy());
            $distance = $row->getAttribute(Document::DISTANCE);
            $this->assertIsFloat($distance);
            $distances[] = $distance;
        }
        $ascending = $distances;
        \sort($ascending);
        $this->assertSame($ascending, $distances);

        $database->deleteCollection($collection);
    }

    private function createEmbeddedProducts(Database $database, string $collection): void
    {
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'name', size: 100, required: true),
                Attribute::string(key: 'category', size: 50, required: true),
                Attribute::vector(key: 'embedding', dimensions: 3, required: true),
            ],
            indexes: [Index::fulltext(key: 'name_search', attributes: ['name'])],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([
            ['laptop', 'Laptop', 'electronics', [1.0, 0.0, 0.0]],
            ['dock', 'Laptop Laptop Dock', 'electronics', [0.0, 1.0, 0.0]],
            ['sleeve', 'Laptop Sleeve', 'clothing', [0.0, 0.0, 1.0]],
            ['novel', 'Novel', 'books', [1.0, 1.0, 0.0]],
        ] as [$id, $name, $category, $embedding]) {
            $database->createDocument($collection, new Document([
                '$id' => $id,
                'name' => $name,
                'category' => $category,
                'embedding' => $embedding,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }
    }

    /**
     * @param  array<Document>  $rows
     * @return list<mixed>
     */
    private function categoriesOf(array $rows): array
    {
        return \array_values(\array_map(fn (Document $row): mixed => $row->getAttribute('category'), $rows));
    }

    /**
     * @param  array<Document>  $rows
     * @return list<string>
     */
    private function idsOf(array $rows): array
    {
        return \array_values(\array_map(fn (Document $row): string => $row->getId(), $rows));
    }

    /**
     * @param  array<string, array{string, string}>  $matches
     */
    private function createSearchMatches(Database $database, string $collection, array $matches): void
    {
        foreach ($matches as $id => [$name, $category]) {
            $database->createDocument($collection, new Document([
                '$id' => $id,
                'name' => $name,
                'category' => $category,
                'price' => 90,
                'stock' => 5,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }
        $database->createIndex($collection, Index::fulltext(key: 'name_search', attributes: ['name']));
    }

    public function testSearchReadsFollowTheirOrderInsteadOfARelevanceRanking(): void
    {
        $database = static::getDatabase();
        $adapter = $database->getAdapter();
        if (! $adapter->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'search_explicit_order';
        $this->createProducts($database, $collection);
        $this->createSearchMatches($database, $collection, [
            'dock' => ['Laptop Laptop Dock', 'electronics'],
            'sleeve' => ['Laptop Sleeve', 'clothing'],
            'bag' => ['Laptop Bag', 'electronics'],
        ]);
        $search = Query::search('name', 'Laptop');

        $selected = $database->find($collection, [Query::select(['name']), $search]);
        $this->assertSame(['Laptop', 'Laptop Laptop Dock', 'Laptop Sleeve', 'Laptop Bag'], $this->namesOf($selected));

        $byName = $database->find($collection, [$search, Query::orderAsc('name')]);
        $this->assertSame(['laptop', 'bag', 'dock', 'sleeve'], $this->idsOf($byName));

        foreach ([...$selected, ...$byName] as $row) {
            $this->assertArrayNotHasKey('_relevance', $row->getArrayCopy());
        }

        if ($adapter->supports(Capability::Aggregations)) {
            foreach ([
                'descending' => [Query::orderDesc('total'), [['electronics', 3], ['clothing', 1]]],
                'ascending' => [Query::orderAsc('total'), [['clothing', 1], ['electronics', 3]]],
            ] as $direction => [$order, $expected]) {
                $groups = $database->aggregate($collection, [Query::count('*', 'total'), Query::groupBy(['category']), $search, $order]);
                $this->assertSame(
                    $expected,
                    \array_map(fn (array $group): array => [$group['category'], $this->intAttribute($group, 'total')], $groups),
                    $direction,
                );
                foreach ($groups as $group) {
                    $this->assertSame(['category', 'total'], $this->sortedAttributeNames($group), $direction);
                }
            }
        }

        $database->deleteCollection($collection);
    }

    public function testSearchPagedWithACursorListsEachMatchOnce(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::IndexFulltext)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'search_cursor_pages';
        $this->createProducts($database, $collection);
        $this->createSearchMatches($database, $collection, [
            'dock' => ['Laptop Laptop Dock', 'electronics'],
            'sleeve' => ['Laptop Sleeve', 'electronics'],
            'bag' => ['Laptop Bag', 'electronics'],
        ]);

        $matches = ['laptop', 'dock', 'sleeve', 'bag'];
        $search = Query::search('name', 'Laptop');
        $after = $this->pageOneByOne($database, $collection, $search, null, Query::cursorAfter(...), \count($matches));
        $before = $this->pageOneByOne($database, $collection, $search, $database->getDocument($collection, 'bag'), Query::cursorBefore(...), \count($matches));

        $this->assertSame(
            ['after' => $matches, 'before' => ['sleeve', 'dock', 'laptop']],
            ['after' => $this->idsOf($after), 'before' => $this->idsOf($before)],
        );
        foreach ([...$after, ...$before] as $document) {
            $this->assertArrayNotHasKey('_relevance', $document->getArrayCopy());
        }

        $unpaged = $database->find($collection, [$search]);
        $this->assertSame($matches, $this->idsOf($unpaged));

        $database->deleteCollection($collection);
    }

    /**
     * @param  callable(Document): Query  $cursorQuery
     * @return list<Document>
     */
    private function pageOneByOne(Database $database, string $collection, Query $search, ?Document $cursor, callable $cursorQuery, int $matches): array
    {
        $documents = [];
        while (\count($documents) <= $matches) {
            $queries = [$search, Query::limit(1)];
            if ($cursor !== null) {
                $queries[] = $cursorQuery($cursor);
            }

            $cursor = $database->find($collection, $queries)[0] ?? null;
            if ($cursor === null) {
                break;
            }

            $documents[] = $cursor;
        }

        return $documents;
    }

    public function testAggregateRowsAreTypedNamedAndDecodedAsAReadReturnsThem(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_typed_rows'.$this->getAggSuffix();
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'label', size: 16, required: true),
                Attribute::integer(key: 'quantity', required: true),
                Attribute::double(key: 'price', required: true),
                Attribute::boolean(key: 'active', required: true),
                Attribute::datetime(key: 'shippedAt', required: true),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([
            ['first', 'a', 1, 1.5, true, '2023-06-01T00:00:00.000+00:00'],
            ['second', 'a', 2, 2.5, false, '2023-06-02T00:00:00.000+00:00'],
            ['third', 'b', 4, 3.5, true, '2023-06-01T00:00:00.000+00:00'],
        ] as [$id, $label, $quantity, $price, $active, $shippedAt]) {
            $database->createDocument($collection, new Document([
                '$id' => $id,
                'label' => $label,
                'quantity' => $quantity,
                'price' => $price,
                'active' => $active,
                'shippedAt' => $shippedAt,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        $totals = $database->aggregate($collection, [
            Query::count('*', 'rows'),
            Query::countDistinct('label', 'labels'),
            Query::sum('quantity', 'units'),
            Query::sum('price', 'revenue'),
            Query::avg('quantity', 'mean'),
            Query::min('quantity', 'fewest'),
            Query::max('price', 'dearest'),
            Query::min('shippedAt', 'firstShipped'),
        ]);
        $this->assertCount(1, $totals);
        $this->assertIsFloat($totals[0]['mean']);
        $this->assertEqualsWithDelta(7 / 3, $totals[0]['mean'], 0.0001);
        $this->assertSame([
            'rows' => 3,
            'labels' => 2,
            'units' => 7,
            'revenue' => 7.5,
            'mean' => $totals[0]['mean'],
            'fewest' => 1,
            'dearest' => 3.5,
            'firstShipped' => '2023-06-01T00:00:00.000+00:00',
        ], $totals[0]);

        $this->assertSame(
            [
                ['rows' => 1, 'active' => false, 'quantity' => 2, '$id' => 'second'],
                ['rows' => 1, 'active' => true, 'quantity' => 1, '$id' => 'first'],
                ['rows' => 1, 'active' => true, 'quantity' => 4, '$id' => 'third'],
            ],
            $database->aggregate($collection, [
                Query::count('*', 'rows'),
                Query::groupBy(['active', 'quantity', '$id']),
                Query::orderAsc('active'),
                Query::orderAsc('quantity'),
            ]),
        );

        $this->assertSame(
            [['count' => 2, 'sum_quantity' => 3, 'label' => 'a'], ['count' => 1, 'sum_quantity' => 4, 'label' => 'b']],
            $database->aggregate($collection, [Query::count('*'), Query::sum('quantity'), Query::groupBy(['label']), Query::orderAsc('label')]),
        );

        $database->deleteCollection($collection);
    }

    public function testCountMatchesTheRowsOfGroupedDistinctAndAggregateReads(): void
    {
        $database = static::getDatabase();
        [$products, $reviews] = $this->createCountedRowsCollections($database);

        $join = Query::join($reviews, 'r', [Query::on('$id', 'product')]);
        $leftJoin = Query::leftJoin($reviews, 'r', [Query::on('$id', 'product')]);
        $fullOuterJoin = Query::fullOuterJoin($reviews, 'r', [Query::on('$id', 'product')]);

        $shapes = [
            'groupBy' => [[Query::count('*', 'n'), Query::groupBy(['category'])], 4, 3],
            'groupBy with having' => [[Query::count('*', 'n'), Query::groupBy(['category']), Query::having([Query::greaterThan('n', 1)])], 3, 2],
            'groupBy with a filter' => [[Query::lessThan('price', 100), Query::count('*', 'n'), Query::groupBy(['category'])], 3, 2],
            'distinct' => [[Query::distinct(), Query::select(['category'])], 4, 3],
            'plain aggregate' => [[Query::sum('price', 'total')], 1, 1],
            'unaliased aggregate' => [[Query::count('*')], 1, 1],
            'left join with groupBy' => [[$leftJoin, Query::count('*', 'n'), Query::groupBy(['category'])], 4, 3],
            'join with groupBy' => [[$join, Query::count('*', 'n'), Query::groupBy(['category'])], 4, 2],
            'distinct over a join' => [[$join, Query::distinct(), Query::select(['category'])], 4, 2],
            'distinct joined attribute' => [[$join, Query::distinct(), Query::select(['r.score'])], 5, 2],
            'distinct over a join without a select' => [[$join, Query::distinct()], 6, 3],
            'full outer join with groupBy' => [[$fullOuterJoin, Query::count('*', 'n'), Query::groupBy(['r.score'])], null, null],
            'full outer join with distinct' => [[$fullOuterJoin, Query::distinct(), Query::select(['category'])], null, null],
        ];

        $documents = [
            'plain' => [[], 10, 5],
            'filtered' => [[Query::lessThan('price', 100)], 6, 3],
            'join' => [[$join], 6, 3],
        ];

        $authorization = $database->getAuthorization();

        try {
            foreach (['admin' => 1, 'viewer' => 2] as $role => $column) {
                $authorization->cleanRoles();
                $authorization->addRole(Role::user($role)->toString());

                foreach ($documents as $label => [$queries, $expectedAdmin, $expectedViewer]) {
                    if ($queries !== [] && $queries[0]->getMethod()->isJoin() && ! $database->getAdapter()->supports(Capability::Joins)) {
                        continue;
                    }

                    $expected = $column === 1 ? $expectedAdmin : $expectedViewer;
                    $this->assertSame($expected, $database->count($products, $queries), "{$label} as {$role}");
                    $this->assertCount($expected, $database->find($products, [...$queries, Query::limit(100)]), "{$label} as {$role}");
                }

                foreach ($shapes as $label => [$queries, $expectedAdmin, $expectedViewer]) {
                    $needsJoins = \array_filter($queries, static fn (Query $query): bool => $query->getMethod()->isJoin()) !== [];
                    if (! $database->getAdapter()->supports(Capability::Aggregations) || ($needsJoins && ! $database->getAdapter()->supports(Capability::Joins))) {
                        $this->assertCountRefused(fn (): int => $database->count($products, $queries), "{$label} as {$role}");

                        continue;
                    }

                    $isAggregation = \array_filter($queries, static fn (Query $query): bool => $query->getMethod()->isAggregate() || $query->getMethod() === Method::GroupBy) !== [];
                    $rows = $isAggregation
                        ? \count($database->aggregate($products, [...$queries, Query::limit(100)]))
                        : \count($database->find($products, [...$queries, Query::limit(100)]));

                    $count = $database->count($products, $queries);
                    $this->assertSame($rows, $count, "{$label} as {$role}: count() and the rows the read returns");
                    $this->assertSame($rows, $database->count($products, [...$queries, Query::limit(1), Query::offset(1)]), "{$label} as {$role}: the page is not counted");

                    $expected = $column === 1 ? $expectedAdmin : $expectedViewer;
                    if ($expected !== null) {
                        $this->assertSame($expected, $count, "{$label} as {$role}");
                    } else {
                        $this->assertGreaterThan(0, $count, "{$label} as {$role}");
                    }

                    $this->assertSame(\min(2, $rows), $database->count($products, $queries, 2), "{$label} as {$role}: capped at max");
                }
            }
        } finally {
            $authorization->cleanRoles();
            $authorization->addRole('any');
            $this->cleanupAggCollections($database, [$products, $reviews]);
        }
    }

    public function testSumAddsUpTheRowsOfGroupedAndDistinctReads(): void
    {
        $database = static::getDatabase();
        [$products, $reviews] = $this->createCountedRowsCollections($database);

        $join = Query::join($reviews, 'r', [Query::on('$id', 'product')]);

        $shapes = [
            'groupBy' => [$reviews, 'score', [Query::count('*', 'n'), Query::groupBy(['score'])], 15, 12],
            'distinct' => [$reviews, 'score', [Query::distinct(), Query::select(['score'])], 15, 12],
            'distinct joined attribute' => [$products, 'r.score', [$join, Query::distinct(), Query::select(['r.score'])], 15, 9],
        ];

        $authorization = $database->getAuthorization();

        try {
            foreach (['admin' => 3, 'viewer' => 4] as $role => $column) {
                $authorization->cleanRoles();
                $authorization->addRole(Role::user($role)->toString());

                $this->assertSame($column === 3 ? 20 : 17, $database->sum($reviews, 'score'), "every review as {$role}");

                foreach ($shapes as $label => $shape) {
                    [$collection, $attribute, $queries] = $shape;
                    $needsJoins = $collection === $products;
                    if (! $database->getAdapter()->supports(Capability::Aggregations) || ($needsJoins && ! $database->getAdapter()->supports(Capability::Joins))) {
                        $this->assertCountRefused(fn (): int|float => $database->sum($collection, $attribute, $queries), "{$label} as {$role}");

                        continue;
                    }

                    $this->assertEquals($shape[$column], $database->sum($collection, $attribute, $queries), "{$label} as {$role}");
                    $this->assertEquals($shape[$column], $database->sum($collection, $attribute, [...$queries, Query::limit(1), Query::offset(1)]), "{$label} as {$role}: the page is not summed");
                }

                if ($database->getAdapter()->supports(Capability::Aggregations)) {
                    $this->assertCountRefused(fn (): int|float => $database->sum($reviews, 'score', [Query::count('*', 'n'), Query::groupBy(['product'])]), "an attribute the groups do not hold as {$role}");
                }
            }
        } finally {
            $authorization->cleanRoles();
            $authorization->addRole('any');
            $this->cleanupAggCollections($database, [$products, $reviews]);
        }
    }

    public function testSumOfGroupedOrDistinctRowsThatOverflowsIsRefused(): void
    {
        $database = static::getDatabase();
        if (! $database->getAdapter()->supports(Capability::Aggregations)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collection = 'agg_rows_overflow'.$this->getAggSuffix();
        $database->createCollection(Collection::create(
            id: $collection,
            attributes: [
                Attribute::string(key: 'series', size: 20, required: true),
                Attribute::double(key: 'reading', required: true),
            ],
            permissions: [Permission::create(Role::any()), Permission::read(Role::any())],
        ));
        foreach ([['huge', 1e308], ['huge', 1e308], ['huge', 9e307], ['sunk', -1e308], ['sunk', -9e307], ['single', 1e308]] as [$series, $reading]) {
            $database->createDocument($collection, new Document([
                'series' => $series,
                'reading' => $reading,
                '$permissions' => [Permission::read(Role::any())],
            ]));
        }

        foreach (['huge', 'sunk'] as $series) {
            foreach ([[Query::count('*', 'n'), Query::groupBy(['reading'])], [Query::distinct(), Query::select(['reading'])]] as $shape) {
                try {
                    $database->sum($collection, 'reading', [Query::equal('series', [$series]), ...$shape]);
                    $this->fail("A sum of {$series} grouped or distinct rows that overflows a double is refused");
                } catch (LimitException) {
                    $this->addToAssertionCount(1);
                }
            }
        }

        $this->assertEqualsWithDelta(1e308, $database->sum($collection, 'reading', [Query::equal('series', ['single']), Query::distinct(), Query::select(['reading'])]), 1e293);

        $database->deleteCollection($collection);
    }

    private function assertCountRefused(callable $count, string $label): void
    {
        $error = null;
        try {
            $count();
        } catch (Throwable $caught) {
            $error = $caught;
        }

        $this->assertInstanceOf(QueryException::class, $error, $label.': '.($error === null ? 'counted' : $error::class.': '.$error->getMessage()));
    }

    /**
     * Products and their reviews, each readable by `user:admin` through the collection and by `user:viewer` only
     * where the document grants it.
     *
     * @return array{string, string}
     */
    private function createCountedRowsCollections(Database $database): array
    {
        $products = 'counted_rows_products';
        $reviews = 'counted_rows_reviews';
        $this->cleanupAggCollections($database, [$products, $reviews]);

        $permissions = [Permission::create(Role::any()), Permission::read(Role::user('admin'))];
        $viewer = [Permission::read(Role::user('viewer'))];

        $database->createCollection(Collection::create(id: $products, attributes: [
            Attribute::string(key: 'category', size: 50, required: true),
            Attribute::integer(key: 'price', required: true),
        ], permissions: $permissions, documentSecurity: true));
        $database->createCollection(Collection::create(id: $reviews, attributes: [
            Attribute::string(key: 'product', size: 36, required: true),
            Attribute::integer(key: 'score', required: true),
        ], permissions: $permissions, documentSecurity: true));

        $rows = [
            $products => [
                'p1' => [['category' => 'electronics', 'price' => 1200], true],
                'p2' => [['category' => 'electronics', 'price' => 800], true],
                'p3' => [['category' => 'electronics', 'price' => 500], false],
                'p4' => [['category' => 'clothing', 'price' => 30], true],
                'p5' => [['category' => 'clothing', 'price' => 50], false],
                'p6' => [['category' => 'clothing', 'price' => 120], false],
                'p7' => [['category' => 'books', 'price' => 15], true],
                'p8' => [['category' => 'books', 'price' => 60], true],
                'p9' => [['category' => 'books', 'price' => 10], false],
                'p10' => [['category' => 'toys', 'price' => 25], false],
            ],
            $reviews => [
                'r1' => [['product' => 'p1', 'score' => 5], true],
                'r2' => [['product' => 'p1', 'score' => 4], true],
                'r3' => [['product' => 'p4', 'score' => 3], false],
                'r4' => [['product' => 'p7', 'score' => 5], true],
                'r5' => [['product' => 'p3', 'score' => 2], true],
                'r6' => [['product' => 'p10', 'score' => 1], true],
            ],
        ];

        foreach ($rows as $collection => $documents) {
            foreach ($documents as $id => [$attributes, $visible]) {
                $database->createDocument($collection, new Document([
                    '$id' => $id,
                    ...$attributes,
                    '$permissions' => $visible ? $viewer : [],
                ]));
            }
        }

        return [$products, $reviews];
    }
}
