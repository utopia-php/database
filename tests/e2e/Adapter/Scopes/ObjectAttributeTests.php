<?php

namespace Tests\E2E\Adapter\Scopes;

use Exception;
use Utopia\Database\Attribute;
use Utopia\Database\Capability;
use Utopia\Database\Collection;
use Utopia\Database\Database;
use Utopia\Database\Document;
use Utopia\Database\Exception\Authorization as AuthorizationException;
use Utopia\Database\Exception\Duplicate as DuplicateException;
use Utopia\Database\Exception\Index as IndexException;
use Utopia\Database\Exception\Query as QueryException;
use Utopia\Database\Exception\Structure as StructureException;
use Utopia\Database\Id;
use Utopia\Database\Index;
use Utopia\Database\Permission;
use Utopia\Database\Query;
use Utopia\Database\Role;
use Utopia\Query\Method;
use Utopia\Query\OrderDirection;
use Utopia\Query\Schema\ColumnType;
use Utopia\Query\Schema\IndexType;

trait ObjectAttributeTests
{
    private function createAttribute(Database $database, string $collectionId, string $attributeId, ColumnType $type, int $size, bool $required, mixed $default = null): void
    {
        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            return;
        }

        $created = $database->createAttribute($collectionId, Attribute::fromArray(['key' => $attributeId, 'type' => $type, 'size' => $size, 'required' => $required, 'default' => $default]));
        $this->assertSame($attributeId, $created->key);
    }

    /**
     * @param  array<int|string, mixed>  $data
     * @param  non-empty-list<int|string>  $path
     */
    private function nestedMetaValue(array $data, array $path): mixed
    {
        $current = $data;
        $lastIndex = count($path) - 1;
        foreach ($path as $index => $key) {
            $this->assertArrayHasKey($key, $current);
            if ($index === $lastIndex) {
                return $current[$key];
            }
            $nested = $current[$key];
            $this->assertIsArray($nested);
            $current = $nested;
        }

        return $current;
    }

    public function testObjectAttribute(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        // Skip test if adapter doesn't support JSONB
        if (! $database->getAdapter()->supports(Capability::Objects)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        // Create object attribute
        $this->createAttribute($database, $collectionId, 'meta', ColumnType::Object, 0, false);

        // Test 1: Create and read document with object attribute
        $doc1 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'meta' => [
                'age' => 25,
                'skills' => ['react', 'node'],
                'user' => [
                    'info' => [
                        'country' => 'IN',
                    ],
                ],
            ],
        ]));

        $this->assertIsArray($doc1->getAttribute('meta'));
        $meta = $doc1->getArray('meta');
        $this->assertEquals(25, $meta['age']);
        $this->assertEquals(['react', 'node'], $meta['skills']);
        $user = $meta['user'] ?? null;
        $this->assertIsArray($user);
        $info = $user['info'] ?? null;
        $this->assertIsArray($info);
        $this->assertEquals('IN', $info['country']);

        // Test 2: Query::equal with simple key-value pair
        $results = $database->find($collectionId, [
            Query::equal('meta', [['age' => 25]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc1', $results[0]->getId());

        // Test 3: Query::equal with nested JSON
        $results = $database->find($collectionId, [
            Query::equal('meta', [[
                'user' => [
                    'info' => [
                        'country' => 'IN',
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc1', $results[0]->getId());

        // Test 4: Query::containsAny for array element
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['skills' => 'react']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc1', $results[0]->getId());

        // Test 5: Create another document with different values
        $doc2 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc2',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'meta' => [
                'age' => 30,
                'skills' => ['python', 'java'],
                'user' => [
                    'info' => [
                        'country' => 'US',
                    ],
                ],
            ],
        ]));

        // Test 6: Query should return only doc1
        $results = $database->find($collectionId, [
            Query::equal('meta', [['age' => 25]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc1', $results[0]->getId());

        // Test 7: Query for doc2
        $results = $database->find($collectionId, [
            Query::equal('meta', [[
                'user' => [
                    'info' => [
                        'country' => 'US',
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc2', $results[0]->getId());

        // Test 8: Update document
        $updatedDoc = $database->updateDocument($collectionId, 'doc1', new Document([
            '$id' => 'doc1',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'age' => 26,
                'skills' => ['react', 'node', 'typescript'],
                'user' => [
                    'info' => [
                        'country' => 'CA',
                    ],
                ],
            ],
        ]));

        $updatedMeta = $updatedDoc->getArray('meta');
        $this->assertEquals(26, $updatedMeta['age']);
        $this->assertEquals(['react', 'node', 'typescript'], $updatedMeta['skills']);
        $updatedUser = $updatedMeta['user'] ?? null;
        $this->assertIsArray($updatedUser);
        $updatedInfo = $updatedUser['info'] ?? null;
        $this->assertIsArray($updatedInfo);
        $this->assertEquals('CA', $updatedInfo['country']);

        // Test 9: Query updated document
        $results = $database->find($collectionId, [
            Query::equal('meta', [['age' => 26]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc1', $results[0]->getId());

        // Test 10: Query with multiple conditions using containsAny
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['skills' => 'typescript']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc1', $results[0]->getId());

        // Test 10a: a multi-field contains needs every field, so notContains keeps documents missing any of them
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['skills' => ['typescript'], 'user' => ['info' => ['country' => 'US']]]]),
        ]);
        $this->assertCount(0, $results);

        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['skills' => ['typescript'], 'user' => ['info' => ['country' => 'CA']]]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('doc1', $results[0]->getId());

        $results = $database->find($collectionId, [
            Query::notContains('meta', [['skills' => ['typescript'], 'user' => ['info' => ['country' => 'US']]]]),
        ]);
        $this->assertCount(2, $results);

        // Test 11: Negative test - query that shouldn't match
        $results = $database->find($collectionId, [
            Query::equal('meta', [['age' => 99]]),
        ]);
        $this->assertCount(0, $results);

        // Test 11d: notEqual on scalar inside object should exclude doc1
        $results = $database->find($collectionId, [
            Query::notEqual('meta', ['age' => 26]),
        ]);
        // Should return doc2 only
        $this->assertCount(1, $results);
        $this->assertEquals('doc2', $results[0]->getId());

        try {
            // test -> not equal allows one value only
            $results = $database->find($collectionId, [
                Query::notEqual('meta', [['age' => 26], ['age' => 27]]),
            ]);
            $this->fail('No query thrown');
        } catch (Exception $e) {
            $this->assertInstanceOf(QueryException::class, $e);
        }

        // Test 11e: notEqual on nested object should exclude doc1
        $results = $database->find($collectionId, [
            Query::notEqual('meta', [
                'user' => [
                    'info' => [
                        'country' => 'CA',
                    ],
                ],
            ]),
        ]);
        // Should return doc2 only
        $this->assertCount(1, $results);
        $this->assertEquals('doc2', $results[0]->getId());

        // Test 11f: a multi-field object matches only documents where every field matches
        $results = $database->find($collectionId, [
            Query::equal('meta', [['age' => 26, 'user' => ['info' => ['country' => 'US']]]]),
        ]);
        $this->assertCount(0, $results);

        $results = $database->find($collectionId, [
            Query::equal('meta', [['age' => 26, 'user' => ['info' => ['country' => 'CA']]]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('doc1', $results[0]->getId());

        $results = $database->find($collectionId, [
            Query::notEqual('meta', ['age' => 26, 'user' => ['info' => ['country' => 'US']]]),
        ]);
        $this->assertCount(2, $results);

        // Test 11a: Test getDocument by ID
        $fetchedDoc = $database->getDocument($collectionId, 'doc1');
        $this->assertEquals('doc1', $fetchedDoc->getId());
        $this->assertIsArray($fetchedDoc->getAttribute('meta'));
        $fetchedMeta = $fetchedDoc->getArray('meta');
        $this->assertEquals(26, $fetchedMeta['age']);
        $this->assertEquals(['react', 'node', 'typescript'], $fetchedMeta['skills']);
        $fetchedUser = $fetchedMeta['user'] ?? null;
        $this->assertIsArray($fetchedUser);
        $fetchedInfo = $fetchedUser['info'] ?? null;
        $this->assertIsArray($fetchedInfo);
        $this->assertEquals('CA', $fetchedInfo['country']);

        // Test 11b: Test Query::select to limit returned attributes
        $results = $database->find($collectionId, [
            Query::select(['$id', 'meta']),
            Query::equal('meta', [['age' => 26]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc1', $results[0]->getId());
        $this->assertIsArray($results[0]->getAttribute('meta'));
        $this->assertEquals(26, $results[0]->getArray('meta')['age']);

        // Test 11c: Test Query::select with only $id (exclude meta)
        $results = $database->find($collectionId, [
            Query::select(['$id']),
            Query::equal('meta', [['age' => 30]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc2', $results[0]->getId());
        // Meta should not be present when not selected
        $this->assertEmpty($results[0]->getAttribute('meta'));

        // Test 12: Test with null value
        $doc3 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc3',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => null,
        ]));
        $this->assertNull($doc3->getAttribute('meta'));

        // Test 13: Test with empty object
        $doc4 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc4',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [],
        ]));
        $this->assertIsArray($doc4->getAttribute('meta'));
        $this->assertEmpty($doc4->getAttribute('meta'));

        // Test 14: Test deeply nested structure (5 levels)
        $doc5 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc5',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'level1' => [
                    'level2' => [
                        'level3' => [
                            'level4' => [
                                'level5' => 'deep_value',
                            ],
                        ],
                    ],
                ],
            ],
        ]));
        $this->assertEquals('deep_value', $this->nestedMetaValue($doc5->getArray('meta'), ['level1', 'level2', 'level3', 'level4', 'level5']));

        // Test 15: Query deeply nested structure
        $results = $database->find($collectionId, [
            Query::equal('meta', [[
                'level1' => [
                    'level2' => [
                        'level3' => [
                            'level4' => [
                                'level5' => 'deep_value',
                            ],
                        ],
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc5', $results[0]->getId());

        // Test 16: Query partial nested path
        $results = $database->find($collectionId, [
            Query::equal('meta', [[
                'level1' => [
                    'level2' => [
                        'level3' => [
                            'level4' => [
                                'level5' => 'deep_value',
                            ],
                        ],
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);

        // Test 17: Test with mixed data types
        $doc6 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc6',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'string' => 'text',
                'number' => 42,
                'float' => 3.14,
                'boolean' => true,
                'null_value' => null,
                'array' => [1, 2, 3],
                'object' => ['key' => 'value'],
            ],
        ]));
        $this->assertEquals('text', $doc6->getArray('meta')['string']);
        $this->assertEquals(42, $doc6->getArray('meta')['number']);
        $this->assertEquals(3.14, $doc6->getArray('meta')['float']);
        $this->assertTrue($doc6->getArray('meta')['boolean']);
        $this->assertNull($doc6->getArray('meta')['null_value']);

        // Test 18: Query with boolean value
        $results = $database->find($collectionId, [
            Query::equal('meta', [['boolean' => true]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc6', $results[0]->getId());

        // Test 19: Query with numeric value
        $results = $database->find($collectionId, [
            Query::equal('meta', [['number' => 42]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc6', $results[0]->getId());

        // Test 20: Query with float value
        $results = $database->find($collectionId, [
            Query::equal('meta', [['float' => 3.14]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc6', $results[0]->getId());

        // Test 21: Test containsAny with multiple array elements
        $doc7 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc7',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'tags' => ['php', 'javascript', 'python', 'go', 'rust'],
            ],
        ]));
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['tags' => 'rust']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc7', $results[0]->getId());

        // Test 22: Test containsAny with numeric array element
        $doc8 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc8',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'scores' => [85, 90, 95, 100],
            ],
        ]));
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['scores' => 95]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc8', $results[0]->getId());

        // Test 23: Negative test - containsAny query that shouldn't match
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['tags' => 'kotlin']]),
        ]);
        $this->assertCount(0, $results);

        // Test 23b: notContains should exclude doc7 (which has 'rust')
        $results = $database->find($collectionId, [
            Query::notContains('meta', [['tags' => 'rust']]),
        ]);
        // Should not include doc7; returns others (at least doc1, doc2, ...)
        $this->assertGreaterThanOrEqual(1, count($results));
        foreach ($results as $doc) {
            if ($doc->getId() === 'doc7') {
                $this->fail('doc7 should not be returned by notContains for rust');
            }
        }

        // Test 24: Test complex nested array within object
        $doc9 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc9',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'projects' => [
                    [
                        'name' => 'Project A',
                        'technologies' => ['react', 'node'],
                        'active' => true,
                    ],
                    [
                        'name' => 'Project B',
                        'technologies' => ['vue', 'python'],
                        'active' => false,
                    ],
                ],
                'company' => 'TechCorp',
            ],
        ]));
        $projects = $doc9->getArray('meta')['projects'] ?? null;
        $this->assertIsArray($projects);
        $this->assertCount(2, $projects);
        $project = $projects[0] ?? null;
        $this->assertIsArray($project);
        $this->assertEquals('Project A', $project['name']);

        // Test 25: Query using equal with nested key
        $results = $database->find($collectionId, [
            Query::equal('meta', [['company' => 'TechCorp']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc9', $results[0]->getId());

        // Test 25b: Query the entire array structure using equal
        $results = $database->find($collectionId, [
            Query::equal('meta', [[
                'projects' => [
                    [
                        'name' => 'Project A',
                        'technologies' => ['react', 'node'],
                        'active' => true,
                    ],
                    [
                        'name' => 'Project B',
                        'technologies' => ['vue', 'python'],
                        'active' => false,
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc9', $results[0]->getId());

        // Test 26: Test with special characters in values
        $doc10 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc10',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'description' => 'Test with "quotes" and \'apostrophes\'',
                'emoji' => '🚀🎉',
                'symbols' => '@#$%^&*()',
            ],
        ]));
        $this->assertEquals('Test with "quotes" and \'apostrophes\'', $doc10->getArray('meta')['description']);
        $this->assertEquals('🚀🎉', $doc10->getArray('meta')['emoji']);

        // Test 27: Query with special characters
        $results = $database->find($collectionId, [
            Query::equal('meta', [['emoji' => '🚀🎉']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc10', $results[0]->getId());

        // Test 28: Test equal query with complete object match
        $doc11 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc11',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'meta' => [
                'config' => [
                    'theme' => 'dark',
                    'language' => 'en',
                ],
            ],
        ]));
        $results = $database->find($collectionId, [
            Query::equal('meta', [['config' => ['theme' => 'dark', 'language' => 'en']]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc11', $results[0]->getId());

        // Test 29: Negative test - partial object match should still work (containment)
        $results = $database->find($collectionId, [
            Query::equal('meta', [['config' => ['theme' => 'dark']]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc11', $results[0]->getId());

        // Test 30: Test updating to empty object
        $updatedDoc11 = $database->updateDocument($collectionId, 'doc11', new Document([
            '$id' => 'doc11',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [],
        ]));
        $this->assertIsArray($updatedDoc11->getAttribute('meta'));
        $this->assertEmpty($updatedDoc11->getAttribute('meta'));

        // Test 31: Test with nested arrays of primitives
        $doc12 = $database->createDocument($collectionId, new Document([
            '$id' => 'doc12',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'matrix' => [
                    [1, 2, 3],
                    [4, 5, 6],
                    [7, 8, 9],
                ],
            ],
        ]));
        $matrix = $doc12->getArray('meta')['matrix'] ?? null;
        $this->assertIsArray($matrix);
        $this->assertEquals([1, 2, 3], $matrix[0]);

        // Test 32: ContainsAny query with nested array
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['matrix' => [[4, 5, 6]]]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc12', $results[0]->getId());

        // Test 33: Test getDocument with various documents
        $fetchedDoc6 = $database->getDocument($collectionId, 'doc6');
        $this->assertEquals('doc6', $fetchedDoc6->getId());
        $this->assertEquals('text', $fetchedDoc6->getArray('meta')['string']);
        $this->assertEquals(42, $fetchedDoc6->getArray('meta')['number']);
        $this->assertTrue($fetchedDoc6->getArray('meta')['boolean']);

        $fetchedDoc10 = $database->getDocument($collectionId, 'doc10');
        $this->assertEquals('🚀🎉', $fetchedDoc10->getArray('meta')['emoji']);
        $this->assertEquals('Test with "quotes" and \'apostrophes\'', $fetchedDoc10->getArray('meta')['description']);

        // Test 34: Test Query::select with complex nested structures
        $results = $database->find($collectionId, [
            Query::select(['$id', '$permissions', 'meta']),
            Query::equal('meta', [[
                'level1' => [
                    'level2' => [
                        'level3' => [
                            'level4' => [
                                'level5' => 'deep_value',
                            ],
                        ],
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('doc5', $results[0]->getId());
        $this->assertEquals('deep_value', $this->nestedMetaValue($results[0]->getArray('meta'), ['level1', 'level2', 'level3', 'level4', 'level5']));

        // Test 35: Test selecting multiple documents and verifying object attributes
        $allDocs = $database->find($collectionId, [
            Query::select(['$id', 'meta']),
            Query::limit(25),
        ]);
        $this->assertGreaterThan(10, count($allDocs));

        // Verify that each document with meta has proper structure
        foreach ($allDocs as $doc) {
            $meta = $doc->getAttribute('meta');
            if ($meta !== null && $meta !== []) {
                $this->assertIsArray($meta, "Document {$doc->getId()} should have array meta");
            }
        }

        // Test 36: Test Query::select with only meta attribute
        $results = $database->find($collectionId, [
            Query::select(['meta']),
            Query::equal('meta', [['tags' => ['php', 'javascript', 'python', 'go', 'rust']]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertIsArray($results[0]->getAttribute('meta'));
        $this->assertEquals(['php', 'javascript', 'python', 'go', 'rust'], $results[0]->getArray('meta')['tags']);

        // Clean up
        $database->deleteCollection($collectionId);
    }

    public function testObjectAttributeGinIndex(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::IndexObject)) {
            $this->markTestSkipped('Adapter does not support object indexes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        // Create object attribute
        $this->createAttribute($database, $collectionId, 'data', ColumnType::Object, 0, false);

        // Test 1: Create Object index on object attribute
        $database->createIndex($collectionId, Index::object(key: 'idx_data_gin', attribute: 'data'));

        // Test 2: Create documents with JSONB data
        $doc1 = $database->createDocument($collectionId, new Document([
            '$id' => 'gin1',
            '$permissions' => [Permission::read(Role::any())],
            'data' => [
                'tags' => ['php', 'javascript', 'python'],
                'config' => [
                    'env' => 'production',
                    'debug' => false,
                ],
                'version' => '1.0.0',
            ],
        ]));

        $doc2 = $database->createDocument($collectionId, new Document([
            '$id' => 'gin2',
            '$permissions' => [Permission::read(Role::any())],
            'data' => [
                'tags' => ['java', 'kotlin', 'scala'],
                'config' => [
                    'env' => 'development',
                    'debug' => true,
                ],
                'version' => '2.0.0',
            ],
        ]));

        // Test 3: Query with equal on indexed JSONB column
        $results = $database->find($collectionId, [
            Query::equal('data', [['config' => ['env' => 'production']]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('gin1', $results[0]->getId());

        // Test 4: Query with contains on indexed JSONB column
        $results = $database->find($collectionId, [
            new Query(Method::Contains, 'data', [['tags' => 'php']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('gin1', $results[0]->getId());

        // Test 5: Verify Object index improves performance for containment queries
        $results = $database->find($collectionId, [
            new Query(Method::Contains, 'data', [['tags' => 'kotlin']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('gin2', $results[0]->getId());

        // Test 6: Try to create Object index on non-object attribute (should fail)
        $this->createAttribute($database, $collectionId, 'name', ColumnType::String, 255, false);

        $exceptionThrown = false;
        try {
            $database->createIndex($collectionId, Index::object(key: 'idx_name_gin', attribute: 'name'));
        } catch (\Exception $e) {
            $exceptionThrown = true;
            $this->assertInstanceOf(IndexException::class, $e);
            $this->assertStringContainsString('Object index can only be created on object attributes', $e->getMessage());
        }
        $this->assertTrue($exceptionThrown, 'Expected Index exception for Object index on non-object attribute');

        // Test 7: Try to create Object index on multiple attributes (should fail)
        $this->createAttribute($database, $collectionId, 'metadata', ColumnType::Object, 0, false);

        $exceptionThrown = false;
        try {
            $database->createIndex($collectionId, Index::fromArray(['key' => 'idx_multi_gin', 'type' => IndexType::Object, 'attributes' => ['data', 'metadata']]));
        } catch (\Exception $e) {
            $exceptionThrown = true;
            $this->assertInstanceOf(IndexException::class, $e);
            $this->assertStringContainsString('Object index can be created on a single object attribute', $e->getMessage());
        }
        $this->assertTrue($exceptionThrown, 'Expected Index exception for Object index on multiple attributes');

        // Test 8: Try to create Object index with orders (should fail)
        $exceptionThrown = false;
        try {
            $database->createIndex($collectionId, Index::fromArray(['key' => 'idx_ordered_gin', 'type' => IndexType::Object, 'attributes' => ['metadata'], 'orders' => [OrderDirection::Asc]]));
        } catch (\Exception $e) {
            $exceptionThrown = true;
            $this->assertInstanceOf(IndexException::class, $e);
            $this->assertStringContainsString('Object index do not support explicit orders', $e->getMessage());
        }
        $this->assertTrue($exceptionThrown, 'Expected Index exception for Object index with orders');

        // Clean up
        $database->deleteCollection($collectionId);
    }

    public function testObjectAttributeInvalidCases(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::Objects) || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        $this->createAttribute($database, $collectionId, 'meta', ColumnType::Object, 0, false);

        $invalidValues = [
            'invalid1' => 'this is a string not an object',
            'invalid2' => 12345,
            'invalid3' => true,
        ];
        foreach ($invalidValues as $id => $value) {
            try {
                $database->createDocument($collectionId, new Document([
                    '$id' => $id,
                    '$permissions' => [Permission::read(Role::any())],
                    'meta' => $value,
                ]));
                $this->fail('Expected Structure exception for a '.\get_debug_type($value).' value');
            } catch (\Throwable $exception) {
                $this->assertInstanceOf(StructureException::class, $exception);
            }
        }

        $database->createDocument($collectionId, new Document([
            '$id' => 'valid1',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'name' => 'John',
                'age' => 30,
                'settings' => [
                    'notifications' => true,
                    'theme' => 'dark',
                ],
            ],
        ]));

        $results = $database->find($collectionId, [
            Query::equal('meta', [['settings' => ['notifications' => false]]]),
        ]);
        $this->assertCount(0, $results, 'Should not match when nested value differs');

        $results = $database->find($collectionId, [
            Query::equal('meta', [['settings' => ['notifications' => true]]]),
        ]);
        $this->assertSame(['valid1'], array_map(fn (Document $document) => $document->getId(), $results), 'Should match when the nested value is equal');

        $results = $database->find($collectionId, [
            Query::equal('meta', [['nonexistent' => 'value']]),
        ]);
        $this->assertCount(0, $results, 'Should not match non-existent keys');

        $database->createDocument($collectionId, new Document([
            '$id' => 'valid2',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'fruits' => ['apple', 'banana', 'orange'],
            ],
        ]));
        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['fruits' => 'grape']]),
        ]);
        $this->assertCount(0, $results, 'Should not match non-existent array element');

        $results = $database->find($collectionId, [
            Query::containsAny('meta', [['fruits' => 'banana']]),
        ]);
        $this->assertSame(['valid2'], array_map(fn (Document $document) => $document->getId(), $results), 'Should match an existing array element');

        $orderTest = $database->createDocument($collectionId, new Document([
            '$id' => 'order_test',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'z_last' => 'value',
                'a_first' => 'value',
                'm_middle' => 'value',
            ],
        ]));
        $meta = $orderTest->getAttribute('meta');
        $this->assertIsArray($meta);
        $this->assertArrayHasKey('z_last', $meta);
        $this->assertArrayHasKey('a_first', $meta);
        $this->assertArrayHasKey('m_middle', $meta);

        $largeStructure = [];
        for ($index = 0; $index < 50; $index++) {
            $largeStructure["key_{$index}"] = [
                'id' => $index,
                'name' => "Item {$index}",
                'values' => range(1, 10),
            ];
        }
        $large = $database->createDocument($collectionId, new Document([
            '$id' => 'large_structure',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => $largeStructure,
        ]));
        $this->assertIsArray($large->getAttribute('meta'));
        $this->assertCount(50, $large->getArray('meta'));

        $results = $database->find($collectionId, [
            Query::equal('meta', [['key_25' => ['id' => 25, 'name' => 'Item 25', 'values' => range(1, 10)]]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('large_structure', $results[0]->getId());

        $fetchedLarge = $database->getDocument($collectionId, 'large_structure');
        $this->assertSame('large_structure', $fetchedLarge->getId());
        $this->assertIsArray($fetchedLarge->getAttribute('meta'));
        $this->assertCount(50, $fetchedLarge->getArray('meta'));
        $this->assertSame(25, $this->nestedMetaValue($fetchedLarge->getArray('meta'), ['key_25', 'id']));
        $this->assertSame('Item 25', $this->nestedMetaValue($fetchedLarge->getArray('meta'), ['key_25', 'name']));

        $results = $database->find($collectionId, [
            Query::select(['$id', 'meta']),
            Query::equal('meta', [['name' => 'John']]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('valid1', $results[0]->getId());
        $this->assertIsArray($results[0]->getAttribute('meta'));
        $this->assertSame('John', $this->nestedMetaValue($results[0]->getArray('meta'), ['name']));
        $this->assertSame(30, $this->nestedMetaValue($results[0]->getArray('meta'), ['age']));

        $fetchedValid1 = $database->getDocument($collectionId, 'valid1');
        $this->assertSame('valid1', $fetchedValid1->getId());
        $this->assertIsArray($fetchedValid1->getAttribute('meta'));
        $this->assertSame('John', $this->nestedMetaValue($fetchedValid1->getArray('meta'), ['name']));
        $this->assertTrue($this->nestedMetaValue($fetchedValid1->getArray('meta'), ['settings', 'notifications']));
        $this->assertSame('dark', $this->nestedMetaValue($fetchedValid1->getArray('meta'), ['settings', 'theme']));

        $results = $database->find($collectionId, [
            Query::select(['$id', '$permissions']),
            Query::equal('meta', [['fruits' => ['apple', 'banana', 'orange']]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertSame('valid2', $results[0]->getId());
        $this->assertEmpty($results[0]->getAttribute('meta'), 'An unselected object attribute must not be returned');

        $this->assertTrue($database->getDocument($collectionId, 'does_not_exist')->isEmpty());

        $defaultSettings = ['config' => ['theme' => 'light', 'lang' => 'en']];
        $this->createAttribute($database, $collectionId, 'settings', ColumnType::Object, 0, false, $defaultSettings);
        $database->createDocument($collectionId, new Document(['$permissions' => [Permission::read(Role::any())]]));
        $database->createDocument($collectionId, new Document([
            'settings' => ['config' => ['theme' => 'dark', 'lang' => 'en']],
            '$permissions' => [Permission::read(Role::any())],
        ]));
        $results = $database->find($collectionId, [
            Query::equal('settings', [['config' => ['theme' => 'light']], ['config' => ['theme' => 'dark']]]),
        ]);
        $this->assertCount(2, $results);

        $results = $database->find($collectionId, [
            Query::containsAny('settings', [['config' => ['lang' => 'en']]]),
        ]);
        $this->assertCount(2, $results);

        $database->deleteCollection($collectionId);
    }

    public function testObjectAttributeDefaults(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::Objects) || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        $this->createAttribute($database, $collectionId, 'metaDefaultEmpty', ColumnType::Object, 0, false, []);
        $this->createAttribute($database, $collectionId, 'settings', ColumnType::Object, 0, false, ['config' => ['theme' => 'light', 'lang' => 'en']]);
        $this->createAttribute($database, $collectionId, 'profile', ColumnType::Object, 0, true, null);
        $this->createAttribute($database, $collectionId, 'profile2', ColumnType::Object, 0, false, ['name' => 'anon']);
        $this->createAttribute($database, $collectionId, 'misc', ColumnType::Object, 0, false, null);

        try {
            $database->createDocument($collectionId, new Document([
                '$id' => 'def1',
                '$permissions' => [Permission::read(Role::any())],
            ]));
            $this->fail('Expected Structure exception for missing required object attribute');
        } catch (\Throwable $exception) {
            $this->assertInstanceOf(StructureException::class, $exception);
        }

        $document = $database->createDocument($collectionId, new Document([
            '$id' => 'def2',
            '$permissions' => [Permission::read(Role::any())],
            'profile' => ['name' => 'provided'],
        ]));

        $this->assertIsArray($document->getAttribute('metaDefaultEmpty'));
        $this->assertEmpty($document->getAttribute('metaDefaultEmpty'));
        $this->assertIsArray($document->getAttribute('settings'));
        $this->assertSame('light', $this->nestedMetaValue($document->getArray('settings'), ['config', 'theme']));
        $this->assertSame('en', $this->nestedMetaValue($document->getArray('settings'), ['config', 'lang']));
        $this->assertSame('provided', $this->nestedMetaValue($document->getArray('profile'), ['name']));
        $this->assertIsArray($document->getAttribute('profile2'));
        $this->assertSame('anon', $this->nestedMetaValue($document->getArray('profile2'), ['name']));
        $this->assertNull($document->getAttribute('misc'));

        $results = $database->find($collectionId, [
            Query::equal('settings', [['config' => ['theme' => 'light']]]),
        ]);
        $this->assertCount(1, $results, 'A materialised object default must be stored, not only returned');
        $this->assertSame('def2', $results[0]->getId());

        $database->deleteCollection($collectionId);
    }

    public function testObjectAttributeIntegersBeyondInt32(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (!$database->getAdapter()->supports(Capability::Objects)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));
        $this->createAttribute($database, $collectionId, 'meta', ColumnType::Object, 0, false);

        // An object attribute has no per-key schema, so there is no typed cast
        // to lean on: whatever the adapter decodes is what reaches the client.
        $database->createDocument($collectionId, new Document([
            '$id' => 'bigInts',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'small' => -42,
                'count' => -3408048000,
                'nested' => ['deep' => 3408048000],
            ],
        ]));

        $database->purgeCachedDocument($collectionId, 'bigInts');
        $meta = $database->getDocument($collectionId, 'bigInts')->getAttribute('meta');
        $this->assertIsArray($meta);
        $nested = $meta['nested'] ?? null;
        $this->assertIsArray($nested);

        $this->assertIsInt($meta['small']);
        $this->assertIsInt($meta['count']);
        $this->assertIsInt($nested['deep']);
        $this->assertEquals([
            'small' => -42,
            'count' => -3408048000,
            'nested' => ['deep' => 3408048000],
        ], $meta);

        // A BSON wrapper serialises as {"$numberLong":"..."}, which is what
        // would reach an API client. Key order is not asserted because jsonb
        // does not preserve it.
        $this->assertStringNotContainsString('$numberLong', json_encode($meta, JSON_THROW_ON_ERROR));

        $database->deleteCollection($collectionId);
    }

    public function testObjectAttributeEmptyObject(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (!$database->getAdapter()->supports(Capability::Objects)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));
        $this->createAttribute($database, $collectionId, 'meta', ColumnType::Object, 0, false);

        $created = $database->createDocument($collectionId, new Document([
            '$id' => 'emptyObject',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => new \stdClass(),
        ]));

        $this->assertSame('{}', json_encode($created->getAttribute('meta')));

        $database->purgeCachedDocument($collectionId, 'emptyObject');
        $read = $database->getDocument($collectionId, 'emptyObject');

        $this->assertSame('{}', json_encode($read->getAttribute('meta')));
        $cached = $database->getDocument($collectionId, 'emptyObject');
        $this->assertSame('{}', json_encode($cached->getAttribute('meta')));

        $updated = $database->updateDocument($collectionId, 'emptyObject', new Document([
            'meta' => new \stdClass(),
        ]));
        $this->assertSame($cached->getUpdatedAt(), $updated->getUpdatedAt());
        $this->assertSame('{}', json_encode($updated->getAttribute('meta')));

        try {
            $database->updateDocument($collectionId, 'emptyObject', new Document([
                'meta' => [],
            ]));
            $this->fail('Changing an empty object to an empty array must require update permission');
        } catch (AuthorizationException) {
            $this->addToAssertionCount(1);
        }

        $database->deleteCollection($collectionId);
    }

    public function testObjectAttributeNestedEmptyObjects(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (!$database->getAdapter()->supports(Capability::Objects)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));
        $this->createAttribute($database, $collectionId, 'meta', ColumnType::Object, 0, false);

        $created = $database->createDocument($collectionId, new Document([
            '$id' => 'nestedEmptyObjects',
            '$permissions' => [Permission::read(Role::any())],
            'meta' => [
                'inner' => new \stdClass(),
                'arr' => [new \stdClass(), ['x' => 1]],
                'emptyArray' => [],
            ],
        ]));
        $createdMeta = $created->getAttribute('meta');
        $this->assertIsArray($createdMeta);
        $createdArray = $createdMeta['arr'] ?? null;
        $this->assertIsArray($createdArray);
        $this->assertSame('{}', json_encode($createdMeta['inner']));
        $this->assertSame('{}', json_encode($createdArray[0]));
        $this->assertSame('{"x":1}', json_encode($createdArray[1]));
        $this->assertSame('[]', json_encode($createdMeta['emptyArray']));

        $database->purgeCachedDocument($collectionId, 'nestedEmptyObjects');
        $readMeta = $database->getDocument($collectionId, 'nestedEmptyObjects')->getAttribute('meta');
        $this->assertIsArray($readMeta);
        $readArray = $readMeta['arr'] ?? null;
        $this->assertIsArray($readArray);
        $this->assertSame('{}', json_encode($readMeta['inner']));
        $this->assertSame('{}', json_encode($readArray[0]));
        $this->assertSame('{"x":1}', json_encode($readArray[1]));
        $this->assertSame('[]', json_encode($readMeta['emptyArray']));

        $cached = $database->getDocument($collectionId, 'nestedEmptyObjects');
        $cachedMeta = $cached->getAttribute('meta');
        $this->assertIsArray($cachedMeta);
        $cachedArray = $cachedMeta['arr'] ?? null;
        $this->assertIsArray($cachedArray);
        $this->assertSame('{}', json_encode($cachedMeta['inner']));
        $this->assertSame('{}', json_encode($cachedArray[0]));
        $this->assertSame('{"x":1}', json_encode($cachedArray[1]));
        $this->assertSame('[]', json_encode($cachedMeta['emptyArray']));

        $updatedMeta = $cachedMeta;
        $updatedMeta['inner'] = new \stdClass();
        $cachedArray[0] = new \stdClass();
        $updatedMeta['arr'] = $cachedArray;
        $updated = $database->updateDocument($collectionId, 'nestedEmptyObjects', new Document([
            'meta' => $updatedMeta,
        ]));
        $this->assertSame($cached->getUpdatedAt(), $updated->getUpdatedAt());

        $database->deleteCollection($collectionId);
    }

    public function testMetadataWithVector(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        // Skip if adapter doesn't support either vectors or object attributes
        if (! $database->getAdapter()->supports(Capability::Vectors) || ! $database->getAdapter()->supports(Capability::Objects)) {
            $this->expectNotToPerformAssertions();

            return;
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        // Attributes: 3D vector and nested metadata object
        $this->createAttribute($database, $collectionId, 'embedding', ColumnType::Vector, 3, true);
        $this->createAttribute($database, $collectionId, 'metadata', ColumnType::Object, 0, false);

        // Seed documents
        $docA = $database->createDocument($collectionId, new Document([
            '$id' => 'vecA',
            '$permissions' => [Permission::read(Role::any())],
            'embedding' => [0.1, 0.2, 0.9],
            'metadata' => [
                'profile' => [
                    'user' => [
                        'info' => [
                            'country' => 'IN',
                            'score' => 100,
                        ],
                    ],
                ],
                'tags' => ['ai', 'ml', 'db'],
                'settings' => [
                    'prefs' => [
                        'theme' => 'dark',
                        'features' => [
                            'experimental' => true,
                        ],
                    ],
                ],
            ],
        ]));

        $docB = $database->createDocument($collectionId, new Document([
            '$id' => 'vecB',
            '$permissions' => [Permission::read(Role::any())],
            'embedding' => [0.2, 0.9, 0.1],
            'metadata' => [
                'profile' => [
                    'user' => [
                        'info' => [
                            'country' => 'US',
                            'score' => 80,
                        ],
                    ],
                ],
                'tags' => ['search', 'analytics'],
                'settings' => [
                    'prefs' => [
                        'theme' => 'light',
                    ],
                ],
            ],
        ]));

        $docC = $database->createDocument($collectionId, new Document([
            '$id' => 'vecC',
            '$permissions' => [Permission::read(Role::any())],
            'embedding' => [0.9, 0.1, 0.2],
            'metadata' => [
                'profile' => [
                    'user' => [
                        'info' => [
                            'country' => 'CA',
                            'score' => 60,
                        ],
                    ],
                ],
                'tags' => ['ml', 'cv'],
                'settings' => [
                    'prefs' => [
                        'theme' => 'dark',
                        'features' => [
                            'experimental' => false,
                        ],
                    ],
                ],
            ],
        ]));

        // 1) Vector similarity: closest to [0.0, 0.0, 1.0] should be vecA
        $results = $database->find($collectionId, [
            Query::vectorCosine('embedding', [0.0, 0.0, 1.0]),
            Query::limit(1),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('vecA', $results[0]->getId());

        // 2) Complex nested metadata equal (partial object containment)
        $results = $database->find($collectionId, [
            Query::equal('metadata', [[
                'profile' => [
                    'user' => [
                        'info' => [
                            'country' => 'IN',
                        ],
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('vecA', $results[0]->getId());

        // 3) Contains on nested array inside metadata
        $results = $database->find($collectionId, [
            new Query(Method::Contains, 'metadata', [[
                'tags' => 'ml',
            ]]),
        ]);
        $this->assertCount(2, $results); // vecA, vecC both have 'ml' in tags

        // 4) Combine vector query with nested metadata filters
        $results = $database->find($collectionId, [
            Query::vectorEuclidean('embedding', [0.0, 1.0, 0.0]),
            Query::equal('metadata', [[
                'settings' => [
                    'prefs' => [
                        'theme' => 'light',
                    ],
                ],
            ]]),
            Query::limit(1),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('vecB', $results[0]->getId());

        // 5) Deep partial containment with boolean nested value
        $results = $database->find($collectionId, [
            Query::equal('metadata', [[
                'settings' => [
                    'prefs' => [
                        'features' => [
                            'experimental' => true,
                        ],
                    ],
                ],
            ]]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('vecA', $results[0]->getId());

        // Cleanup
        $database->deleteCollection($collectionId);
    }

    public function testNestedObjectAttributeIndexes(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Adapter does not support attributes (schemaful required for nested object attribute indexes)');
        }

        if (! $database->getAdapter()->supports(Capability::IndexObject)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        // Base attributes
        $this->createAttribute($database, $collectionId, 'profile', ColumnType::Object, 0, false);
        $this->createAttribute($database, $collectionId, 'name', ColumnType::String, 255, false);

        // 1) KEY index on a nested object path (dot notation)

        // 2) UNIQUE index on a nested object path should enforce uniqueness on insert
        $database->createIndex($collectionId, Index::unique(key: 'idx_profile_email_unique', attributes: ['profile.user.email']));

        $database->createDocument($collectionId, new Document([
            '$id' => 'nest1',
            '$permissions' => [Permission::read(Role::any())],
            'profile' => [
                'user' => [
                    'email' => 'a@example.com',
                    'info' => [
                        'country' => 'IN',
                    ],
                ],
            ],
        ]));

        try {
            $database->createDocument($collectionId, new Document([
                '$id' => 'nest2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'a@example.com', // duplicate
                        'info' => [
                            'country' => 'US',
                        ],
                    ],
                ],
            ]));
            $this->fail('Expected Duplicate exception for UNIQUE index on nested object path');
        } catch (Exception $e) {
            $this->assertInstanceOf(DuplicateException::class, $e);
        }

        // 3) INDEX_OBJECT must NOT be allowed on nested paths
        try {
            $database->createIndex($collectionId, Index::object(key: 'idx_profile_nested_object', attribute: 'profile.user.email'));
        } catch (Exception $e) {
            $this->assertInstanceOf(IndexException::class, $e);
        }

        // 4) Nested path indexes must only be allowed when base attribute is VAR_OBJECT
        try {
            $database->createIndex($collectionId, Index::key(key: 'idx_name_nested', attributes: ['name.first']));
            $this->fail('Expected Type exception for nested index on non-object base attribute');
        } catch (Exception $e) {
            $this->assertInstanceOf(IndexException::class, $e);
        }

        $database->deleteCollection($collectionId);
    }

    public function testQueryNestedAttribute(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Adapter does not support attributes (schemaful required for nested object attribute indexes)');
        }

        if (! $database->getAdapter()->supports(Capability::IndexObject)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        // Base attributes
        $this->createAttribute($database, $collectionId, 'profile', ColumnType::Object, 0, false);
        $this->createAttribute($database, $collectionId, 'name', ColumnType::String, 255, false);

        // Create index on nested email path
        $database->createIndex($collectionId, Index::key(key: 'idx_profile_email', attributes: ['profile.user.email']));

        // Seed documents with different nested values
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'd1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'alice@example.com',
                        'info' => [
                            'country' => 'IN',
                            'city' => 'BLR',
                        ],
                    ],
                ],
                'name' => 'Alice',
            ]),
            new Document([
                '$id' => 'd2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'bob@example.com',
                        'info' => [
                            'country' => 'US',
                            'city' => 'NYC',
                        ],
                    ],
                ],
                'name' => 'Bob',
            ]),
            new Document([
                '$id' => 'd3',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'carol@test.org',
                        'info' => [
                            'country' => 'CA',
                            'city' => 'TOR',
                        ],
                    ],
                ],
                'name' => 'Carol',
            ]),
        ]);

        // Equal on nested email
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['bob@example.com']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('d2', $results[0]->getId());

        // Starts with on nested email
        $results = $database->find($collectionId, [
            Query::startsWith('profile.user.email', 'alice@'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('d1', $results[0]->getId());

        // Ends with on nested email
        $results = $database->find($collectionId, [
            Query::endsWith('profile.user.email', 'test.org'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('d3', $results[0]->getId());

        // Contains on nested country (as text)
        $results = $database->find($collectionId, [
            Query::containsString('profile.user.info.country', ['US']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('d2', $results[0]->getId());

        // AND: country IN + email suffix
        $results = $database->find($collectionId, [
            Query::and([
                Query::equal('profile.user.info.country', ['IN']),
                Query::endsWith('profile.user.email', 'example.com'),
            ]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('d1', $results[0]->getId());

        // OR: match either country = CA or email starts with bob@
        $results = $database->find($collectionId, [
            Query::or([
                Query::equal('profile.user.info.country', ['CA']),
                Query::startsWith('profile.user.email', 'bob@'),
            ]),
        ]);
        $this->assertCount(2, $results);
        $ids = \array_map(fn (Document $d) => $d->getId(), $results);
        \sort($ids);
        $this->assertEquals(['d2', 'd3'], $ids);

        // NOT: exclude emails ending with example.com
        $results = $database->find($collectionId, [
            Query::notEndsWith('profile.user.email', 'example.com'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('d3', $results[0]->getId());

        $database->deleteCollection($collectionId);
    }

    public function testObjectPathKeysOutsideTheAllowedCharsAreRefused(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::Objects) || ! $database->getAdapter()->supports(Capability::DefinedAttributes)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));
        $this->createAttribute($database, $collectionId, 'meta', ColumnType::Object, 0, false);
        $this->createAttribute($database, $collectionId, 'secret', ColumnType::String, 64, false);

        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'd1',
                '$permissions' => [Permission::read(Role::any())],
                'meta' => ['a' => 'x'],
                'secret' => 's1',
            ]),
            new Document([
                '$id' => 'd2',
                '$permissions' => [Permission::read(Role::any())],
                'meta' => ['a' => 'y'],
                'secret' => 's2',
            ]),
        ]);

        $paths = [
            "meta.a' IN ('x') OR secret='s2' OR 'x",
            "meta.a'||(select 1)||'",
            "meta.a' OR 1=1 --",
            "meta.a'b.c",
        ];

        foreach ($paths as $path) {
            foreach ([Query::equal($path, ['x']), Query::or([Query::equal('meta.a', ['x']), Query::startsWith($path, 'x')])] as $query) {
                try {
                    $database->find($collectionId, [$query]);
                    $this->fail('Expected the path to be refused: '.$path);
                } catch (QueryException $error) {
                    $this->assertStringContainsString('Invalid object path', $error->getMessage());
                }
            }
        }

        foreach ($paths as $path) {
            foreach ([Query::equal($path, ['x']), Query::or([Query::equal('meta.a', ['x']), Query::startsWith($path, 'x')])] as $query) {
                try {
                    /** @var array<Document> $found */
                    $found = $database->skipValidation(fn () => $database->find($collectionId, [$query]));
                    $counted = $database->skipValidation(fn () => $database->count($collectionId, [$query]));
                } catch (QueryException) {
                    continue;
                }

                $ids = \array_map(static fn (Document $document): string => $document->getId(), $found);
                $this->assertNotContains('d2', $ids, 'A path that names no stored key matched d2: '.$path);
                $this->assertLessThanOrEqual(1, $counted, 'A path that names no stored key counted d2: '.$path);
            }
        }

        $results = $database->find($collectionId, [Query::equal('meta.a', ['x'])]);
        $this->assertSame(['d1'], \array_map(static fn (Document $document): string => $document->getId(), $results));

        $database->deleteCollection($collectionId);
    }

    public function testNestedObjectAttributeEdgeCases(): void
    {
        /** @var Database $database */
        $database = static::getDatabase();

        if (! $database->getAdapter()->supports(Capability::Objects)) {
            $this->markTestSkipped('Adapter does not support object attributes');
        }

        $collectionId = Id::unique();
        $database->createCollection(Collection::create(id: $collectionId));

        // Base attributes
        $this->createAttribute($database, $collectionId, 'profile', ColumnType::Object, 0, false);
        $this->createAttribute($database, $collectionId, 'name', ColumnType::String, 255, false);
        $this->createAttribute($database, $collectionId, 'age', ColumnType::Integer, 0, false);

        // Edge Case 1: Deep nesting (5 levels deep)
        $database->createIndex($collectionId, Index::key(key: 'idx_deep_nest', attributes: ['profile.level1.level2.level3.level4.value']));

        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'deep1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'level1' => [
                        'level2' => [
                            'level3' => [
                                'level4' => [
                                    'value' => 'deep_value_1',
                                ],
                            ],
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'deep2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'level1' => [
                        'level2' => [
                            'level3' => [
                                'level4' => [
                                    'value' => 'deep_value_2',
                                ],
                            ],
                        ],
                    ],
                ],
            ]),
        ]);

        if ($database->getAdapter()->supports(Capability::DefinedAttributes)) {
            try {
                $database->find($collectionId, [
                    Query::equal('profile.level1.level2.level3.level4.value', [10]),
                ]);
                $this->fail('Expected nesting as string');
            } catch (Exception $e) {
                $this->assertInstanceOf(QueryException::class, $e);
                $this->assertEquals('Invalid query: Query value is invalid for attribute "profile"', $e->getMessage());
            }
        }

        $results = $database->find($collectionId, [
            Query::equal('profile.level1.level2.level3.level4.value', ['deep_value_1']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('deep1', $results[0]->getId());

        // Edge Case 2: Multiple nested indexes on same base attribute
        $database->createIndex($collectionId, Index::key(key: 'idx_email', attributes: ['profile.user.email']));
        $database->createIndex($collectionId, Index::key(key: 'idx_country', attributes: ['profile.user.info.country']));
        $database->createIndex($collectionId, Index::key(key: 'idx_city', attributes: ['profile.user.info.city']));

        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'multi1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'multi1@test.com',
                        'info' => [
                            'country' => 'US',
                            'city' => 'NYC',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'multi2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'multi2@test.com',
                        'info' => [
                            'country' => 'CA',
                            'city' => 'TOR',
                        ],
                    ],
                ],
            ]),
        ]);

        // Query using first nested index
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['multi1@test.com']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('multi1', $results[0]->getId());

        // Query using second nested index
        $results = $database->find($collectionId, [
            Query::equal('profile.user.info.country', ['US']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('multi1', $results[0]->getId());

        // Query using third nested index
        $results = $database->find($collectionId, [
            Query::equal('profile.user.info.city', ['TOR']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('multi2', $results[0]->getId());

        // Edge Case 3: Null/missing nested values
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'null1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => null, // null value
                        'info' => [
                            'country' => 'US',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'null2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        // missing email key entirely
                        'info' => [
                            'country' => 'CA',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'null3',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => null, // entire profile is null
            ]),
        ]);

        // Query for null email should not match null1 (null values typically don't match equal queries)
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['non-existent@test.com']),
        ]);
        // Should not include null1, null2, or null3
        foreach ($results as $doc) {
            $this->assertNotEquals('null1', $doc->getId());
            $this->assertNotEquals('null2', $doc->getId());
            $this->assertNotEquals('null3', $doc->getId());
        }

        // Edge Case 4: Mixed queries (nested + regular attributes)
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'mixed1',
                '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
                'name' => 'Alice',
                'age' => 25,
                'profile' => [
                    'user' => [
                        'email' => 'alice.mixed@test.com',
                        'info' => [
                            'country' => 'US',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'mixed2',
                '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
                'name' => 'Bob',
                'age' => 30,
                'profile' => [
                    'user' => [
                        'email' => 'bob.mixed@test.com',
                        'info' => [
                            'country' => 'CA',
                        ],
                    ],
                ],
            ]),
        ]);

        // Create indexes on regular attributes
        $database->createIndex($collectionId, Index::key(key: 'idx_name', attributes: ['name']));
        $database->createIndex($collectionId, Index::key(key: 'idx_age', attributes: ['age']));

        // Combined query: nested path + regular attribute
        $results = $database->find($collectionId, [
            Query::equal('profile.user.info.country', ['US']),
            Query::equal('name', ['Alice']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('mixed1', $results[0]->getId());

        // Combined query: nested path + regular attribute with AND
        $results = $database->find($collectionId, [
            Query::and([
                Query::equal('profile.user.email', ['bob.mixed@test.com']),
                Query::equal('age', [30]),
            ]),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('mixed2', $results[0]->getId());

        // Edge Case 5: Update operations affecting nested indexed paths
        $database->updateDocument($collectionId, 'mixed1', new Document([
            '$id' => 'mixed1',
            '$permissions' => [Permission::read(Role::any()), Permission::update(Role::any())],
            'name' => 'Alice Updated',
            'age' => 26,
            'profile' => [
                'user' => [
                    'email' => 'alice.updated@test.com', // changed email
                    'info' => [
                        'country' => 'CA', // changed country
                    ],
                ],
            ],
        ]));

        // Query with old email should not match
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['alice.mixed@test.com']),
        ]);
        foreach ($results as $doc) {
            $this->assertNotEquals('mixed1', $doc->getId());
        }

        // Query with new email should match
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['alice.updated@test.com']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('mixed1', $results[0]->getId());

        // Query with new country should match
        $results = $database->find($collectionId, [
            Query::equal('profile.user.info.country', ['CA']),
        ]);
        $this->assertGreaterThanOrEqual(2, count($results)); // Should include mixed1 and mixed2

        // Edge Case 6: Query on non-indexed nested path
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'noindex1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'noindex1@test.com',
                        'info' => [
                            'country' => 'US',
                            'phone' => '+1234567890', // no index on this path
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'noindex2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'noindex2@test.com',
                        'info' => [
                            'country' => 'CA',
                            'phone' => '+9876543210', // no index on this path
                        ],
                    ],
                ],
            ]),
        ]);

        // Query on non-indexed nested path should still work
        $results = $database->find($collectionId, [
            Query::equal('profile.user.info.phone', ['+1234567890']),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('noindex1', $results[0]->getId());

        // Edge Case 7: Complex query combinations with nested paths
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'complex1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'complex1@test.com',
                        'info' => [
                            'country' => 'US',
                            'city' => 'NYC',
                            'zip' => '10001',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'complex2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'complex2@test.com',
                        'info' => [
                            'country' => 'US',
                            'city' => 'LAX',
                            'zip' => '90001',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'complex3',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'complex3@test.com',
                        'info' => [
                            'country' => 'CA',
                            'city' => 'TOR',
                            'zip' => 'M5H1A1',
                        ],
                    ],
                ],
            ]),
        ]);

        // Complex AND with multiple nested paths
        $results = $database->find($collectionId, [
            Query::and([
                Query::equal('profile.user.info.country', ['US']),
                Query::equal('profile.user.info.city', ['NYC']),
            ]),
        ]);

        $this->assertCount(2, $results);

        // Complex OR with nested paths
        $results = $database->find($collectionId, [
            Query::or([
                Query::equal('profile.user.info.city', ['NYC']),
                Query::equal('profile.user.info.city', ['TOR']),
            ]),
        ]);
        $this->assertCount(4, $results);
        $ids = \array_map(fn (Document $d) => $d->getId(), $results);
        \sort($ids);
        $this->assertEquals(['complex1', 'complex3', 'multi1', 'multi2'], $ids);

        // Complex nested AND/OR combination
        $results = $database->find($collectionId, [
            Query::and([
                Query::equal('profile.user.info.country', ['US']),
                Query::or([
                    Query::equal('profile.user.info.city', ['NYC']),
                    Query::equal('profile.user.info.city', ['LAX']),
                ]),
            ]),
        ]);
        $this->assertCount(3, $results);
        $ids = \array_map(fn (Document $d) => $d->getId(), $results);
        \sort($ids);
        $this->assertEquals(['complex1', 'complex2', 'multi1'], $ids);

        // Edge Case 8: Order/limit/offset with nested queries
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'order1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'a@order.com',
                        'info' => [
                            'country' => 'US',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'order2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'b@order.com',
                        'info' => [
                            'country' => 'US',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'order3',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'c@order.com',
                        'info' => [
                            'country' => 'US',
                        ],
                    ],
                ],
            ]),
        ]);

        // Limit with nested query
        $results = $database->find($collectionId, [
            Query::equal('profile.user.info.country', ['US']),
            Query::limit(2),
        ]);
        $this->assertCount(2, $results);

        // Offset with nested query
        $results = $database->find($collectionId, [
            Query::equal('profile.user.info.country', ['US']),
            Query::offset(1),
            Query::limit(1),
        ]);
        $this->assertCount(1, $results);

        // Edge Case 9: Empty strings in nested paths
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'empty1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => '', // empty string
                        'info' => [
                            'country' => 'US',
                        ],
                    ],
                ],
            ]),
        ]);

        // Query for empty string
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['']),
        ]);
        $this->assertGreaterThanOrEqual(1, count($results));
        $found = false;
        foreach ($results as $doc) {
            if ($doc->getId() === 'empty1') {
                $found = true;
                break;
            }
        }
        $this->assertTrue($found, 'Should find document with empty email');

        // Edge Case 10: Index deletion and re-creation
        $database->deleteIndex($collectionId, 'idx_email');

        // Query should still work without index (just slower)
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['alice.updated@test.com']),
        ]);
        $this->assertGreaterThanOrEqual(1, count($results));

        // Re-create index
        $database->createIndex($collectionId, Index::key(key: 'idx_email_recreated', attributes: ['profile.user.email']));

        // Query should still work with recreated index
        $results = $database->find($collectionId, [
            Query::equal('profile.user.email', ['alice.updated@test.com']),
        ]);
        $this->assertGreaterThanOrEqual(1, count($results));

        // Edge Case 11: UNIQUE index with updates (duplicate prevention)
        if ($database->getAdapter()->supports(Capability::IndexIdentical)) {
            $database->createIndex($collectionId, Index::unique(key: 'idx_unique_email', attributes: ['profile.user.email']));

            // Try to create duplicate
            try {
                $database->createDocument($collectionId, new Document([
                    '$id' => 'duplicate1',
                    '$permissions' => [Permission::read(Role::any())],
                    'profile' => [
                        'user' => [
                            'email' => 'alice.updated@test.com', // duplicate
                            'info' => [
                                'country' => 'XX',
                            ],
                        ],
                    ],
                ]));
                $this->fail('Expected Duplicate exception for UNIQUE index');
            } catch (Exception $e) {
                $this->assertInstanceOf(DuplicateException::class, $e);
            }
        }

        // Edge Case 12: Query with startsWith/endsWith/contains on nested paths
        $database->createDocuments($collectionId, [
            new Document([
                '$id' => 'text1',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'text1@example.org',
                        'info' => [
                            'country' => 'United States',
                            'city' => 'New York City',
                        ],
                    ],
                ],
            ]),
            new Document([
                '$id' => 'text2',
                '$permissions' => [Permission::read(Role::any())],
                'profile' => [
                    'user' => [
                        'email' => 'text2@test.com',
                        'info' => [
                            'country' => 'United Kingdom',
                            'city' => 'London',
                        ],
                    ],
                ],
            ]),
        ]);

        // startsWith on nested path
        $results = $database->find($collectionId, [
            Query::startsWith('profile.user.email', 'text1@'),
        ]);
        $this->assertCount(1, $results);
        $this->assertEquals('text1', $results[0]->getId());

        // containsString on nested path
        $results = $database->find($collectionId, [
            Query::containsString('profile.user.info.country', ['United']),
        ]);
        $this->assertGreaterThanOrEqual(2, count($results));

        $database->deleteCollection($collectionId);
    }
}
