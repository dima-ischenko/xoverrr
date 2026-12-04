import time
import warnings

import numpy as np
import pandas as pd
import pytest

from xoverrr.compare import (clean_recently_changed_data, compare_dataframes,
                             cross_fill_missing_dates, get_dataframe_size_gb,
                             prepare_dataframe, validate_dataframe_size)
from xoverrr.constants import (FLAG_VALUE_NO, FLAG_VALUE_YES,
                               XRECENTLY_CHANGED_COLUMN)
from xoverrr.reporting import (append_report_run_header,
                               format_report_collection)
from xoverrr.stats import (CheckDetails, CheckStats, build_check_stats,
                           quality_scores)


class TestUtils:
    """Unit tests for utility functions"""

    def test_prepare_dataframe_basic(self):
        """Test basic dataframe preparation with null handling"""
        df = pd.DataFrame(
            {
                'col1': [1, 2, np.nan, 4],
                'col2': ['a', ' ', None, 'd'],
                'col3': [1.0, 2.5, 3.0, 4.0],
            }
        )

        with warnings.catch_warnings():
            warnings.simplefilter('error')
            result = prepare_dataframe(df)

        assert result.shape == df.shape
        assert result['col1'].iloc[2] == 'N/A'
        assert result['col2'].iloc[1] == 'N/A'
        assert result['col2'].iloc[2] == 'N/A'

    def test_compare_dataframes_identical(self):
        """Test comparison of identical dataframes"""
        df1 = pd.DataFrame(
            {'id': [1, 2, 3], 'name': ['Alice', 'Bob', 'Charlie'], 'age': [25, 30, 35]}
        )

        df2 = pd.DataFrame(
            {'id': [1, 2, 3], 'name': ['Alice', 'Bob', 'Charlie'], 'age': [25, 30, 35]}
        )

        stats, details = compare_dataframes(df1, df2, ['id'], 3)

        assert stats.total_source_rows == 3
        assert stats.total_target_rows == 3
        assert stats.comparable_rows == 3
        assert stats.passed_rows == 3
        assert stats.final_diff_score == pytest.approx(0.0, rel=1e-5)

    @pytest.mark.parametrize(
        'df1_ids, df2_ids, expected_score',
        [
            ([1, 2, 3], [1, 2, 3], 0.0),  # Идентичные
            ([1, 2, 3], [1, 2, 4], 15.0),  # Разные ключи
            ([1, 2, 3], [1, 2, 3], 0.0),  # Идентичные значения
        ],
    )
    def test_compare_dataframes_parametrized(self, df1_ids, df2_ids, expected_score):
        """Parametrized test for dataframe comparison"""
        df1 = pd.DataFrame({'id': df1_ids, 'value': ['A', 'B', 'C']})

        df2 = pd.DataFrame(
            {'id': df2_ids, 'value': ['A', 'B', 'C' if df1_ids == df2_ids else 'X']}
        )

        stats, details = compare_dataframes(df1, df2, ['id'])
        assert stats.final_diff_score == pytest.approx(expected_score, rel=1e-5)

    def test_compare_dataframes_different_values(self):
        """Test check with different values"""
        df1 = pd.DataFrame(
            {'id': [1, 2, 3], 'name': ['Alice', 'Bob', 'Charlie'], 'age': [25, 30, 35]}
        )

        df2 = pd.DataFrame(
            {
                'id': [1, 2, 3],
                'name': ['Alice', 'Robert', 'Charlie'],
                'age': [25, 31, 36],
            }
        )

        stats, details = compare_dataframes(df1, df2, ['id'], 3)

        assert stats.comparable_rows == 3
        expected_score = (2 / 3) * 100 * 0.5
        assert stats.final_diff_score == pytest.approx(expected_score, rel=1e-5)
        assert len(details.issue_examples) == 3

    def test_compare_dataframes_empty(self):
        """Test check with empty dataframes"""
        df1 = pd.DataFrame({'id': [], 'name': []})
        df2 = pd.DataFrame({'id': [], 'name': []})

        stats, details = compare_dataframes(df1, df2, ['id'], 3)
        assert stats is None
        assert details is None

    def test_compare_dataframes_missing_columns_raises(self):
        """Test check with missing key columns raises error"""
        df1 = pd.DataFrame({'id': [1], 'name': ['Alice']})
        df2 = pd.DataFrame({'name': ['Alice']})  # Missing id column

        with pytest.raises(ValueError, match='Key columns missing in target'):
            compare_dataframes(df1, df2, ['id'], 3)

    def test_cross_fill_missing_dates(self):
        """Test cross-filling missing dates"""
        df1 = pd.DataFrame(
            {'dt': pd.to_datetime(['2023-01-01', '2023-01-02']), 'cnt': [10, 20]}
        )

        df2 = pd.DataFrame(
            {'dt': pd.to_datetime(['2023-01-02', '2023-01-03']), 'cnt': [15, 25]}
        )

        result1, result2 = cross_fill_missing_dates(df1, df2)

        assert len(result1) == 3
        assert len(result2) == 3
        assert result1['cnt'].sum() == 30
        assert result2['cnt'].sum() == 40

    def test_performance_small_dataframe(self):
        """Performance test for small dataframes"""
        n_records = 10000

        df1 = pd.DataFrame(
            {
                'id': range(n_records),
                'value': [f'text_{i}' for i in range(n_records)],
                'value2': [f'text_{i}' for i in range(n_records)],
                'value3': [f'text_{i}' for i in range(n_records)],
                'value4': [f'text_{i}' for i in range(n_records)],
                'value5': [f'text_{i}' for i in range(n_records)],
                'value6': [f'text_{i}' for i in range(n_records)],
                'value7': [f'text_{i}' for i in range(n_records)],
                'value8': [f'text_{i}' for i in range(n_records)],
                'value9': [f'text_{i}' for i in range(n_records)],
                'value10': [f'text_{i}' for i in range(n_records)],
            }
        )

        df2 = df1.copy()
        df2.loc[10:15, 'value'] = 'modified'

        start_time = time.time()
        stats, details = compare_dataframes(df1, df2, ['id'])
        execution_time = time.time() - start_time

        assert execution_time < 1.0  # Should complete in <1 second
        assert stats.final_diff_score == pytest.approx(0.03, rel=1e-5)

    def test_performance_medium_dataframe(self):
        """Performance test for medium dataframes"""
        n_records = 1000 * 1000

        df1 = pd.DataFrame(
            {
                'id': range(1, n_records + 1),
                'int_col': 1,
                'float_col': np.random.rand(n_records),
                'str_col': [f'text_{i}' for i in range(n_records)],
                'str_col2': [f'text_a_{i}' for i in range(n_records)],
                'str_col3': [f'text_b_{i}' for i in range(n_records)],
                'str_col4': [f'text_c_{i}' for i in range(n_records)],
                'str_col5': [f'text_d_{i}' for i in range(n_records)],
                'str_col6': [f'text_d_{i}' for i in range(n_records)],
                'bool_col': np.random.choice([True, False], n_records),
            }
        )

        df2 = df1.copy()

        # Change few records
        k = 100
        change_indices = np.random.choice(
            np.arange(1, n_records), size=k, replace=False
        )
        for idx in change_indices:
            df2.loc[idx, 'float_col'] += 0.1
        df2.loc[change_indices[0], 'str_col'] = 'pink_floyd'

        # Add one record to df2
        new_record = {
            'id': n_records + 1,
            'int_col': 100500,
            'float_col': -0.42,
            'str_col': 'limp_bizkit',
            'str_col2': 'alice_cooper',
            'str_col3': 'rammstein',
            'str_col4': 'him',
            'str_col5': 'nine inch nails',
            'str_col6': 'prodigy',
            'bool_col': True,
        }
        df2 = pd.concat([df2, pd.DataFrame([new_record])], ignore_index=True)

        start_time = time.time()
        stats, details = compare_dataframes(df1, df2, ['id'])
        execution_time = time.time() - start_time

        assert execution_time < 5.0  # Should complete in <5 seconds
        assert stats.final_diff_score > 0.0
        assert stats.final_diff_score < 0.1

    def test_compound_primary_key(self):
        """Test check with compound primary key"""
        df1 = pd.DataFrame(
            {'id1': [1, 1, 2], 'id2': ['a', 'b', 'a'], 'value': [10, 20, 30]}
        )

        df2 = pd.DataFrame(
            {'id1': [1, 2, 2], 'id2': ['a', 'a', 'b'], 'value': [10, 30, 40]}
        )

        stats, details = compare_dataframes(df1, df2, ['id1', 'id2'])

        assert stats.comparable_rows == 2  # (1,a) and (2,a)
        assert stats.only_source_rows == 1  # (1,b)
        assert stats.only_target_rows == 1  # (2,b)
        expected_score = 50.0 * 0.15 + 50.0 * 0.15
        assert stats.final_diff_score == pytest.approx(expected_score, rel=1e-5)

    def test_duplicate_primary_keys_in_source(self):
        """Test handling of duplicate primary keys within source dataframe"""
        df1 = pd.DataFrame(
            {
                'pk': [1, 1, 2, 3],  # Duplicate PK=1
                'value': ['A', 'B', 'C', 'D'],
            }
        )

        df2 = pd.DataFrame({'pk': [1, 2, 3, 4], 'value': ['A', 'C', 'D', 'E']})

        stats, details = compare_dataframes(df1, df2, ['pk'], 3)
        assert stats.final_diff_score == pytest.approx(7.5, rel=1e-5)

    def test_get_dataframe_size_gb(self):
        """Test dataframe size calculation"""
        df = pd.DataFrame({'col': range(1000)})
        size_gb = get_dataframe_size_gb(df)

        assert size_gb > 0.0
        assert size_gb < 0.1

    def test_validate_dataframe_size_raises_on_exceed(self):
        """Test validation raises exception when size exceeds limit"""
        df = pd.DataFrame({'col': range(10_000_000)})  # Large dataframe

        with pytest.raises(ValueError, match='DataFrame size.*exceeds limit'):
            validate_dataframe_size(df, max_size_gb=0.01)  # 10MB limit

    def test_clean_recently_changed_data(self):
        """Test cleaning recently changed data"""
        df1 = pd.DataFrame(
            {
                'id': [1, 2, 3, 4],
                'value': ['A', 'B', 'C', 'D'],
                XRECENTLY_CHANGED_COLUMN: [
                    FLAG_VALUE_YES,
                    FLAG_VALUE_NO,
                    FLAG_VALUE_YES,
                    FLAG_VALUE_NO,
                ],
            }
        )

        df2 = pd.DataFrame(
            {
                'id': [1, 2, 3, 5],
                'value': ['A', 'B', 'X', 'E'],
                XRECENTLY_CHANGED_COLUMN: [
                    FLAG_VALUE_NO,
                    FLAG_VALUE_YES,
                    FLAG_VALUE_NO,
                    FLAG_VALUE_NO,
                ],
            }
        )

        df1_clean, df2_clean = clean_recently_changed_data(df1, df2, ['id'])

        assert 2 not in df1_clean['id'].values
        assert 3 not in df1_clean['id'].values
        assert 1 not in df1_clean['id'].values
        assert XRECENTLY_CHANGED_COLUMN not in df1_clean.columns

    def test_compare_dataframes_different_keys(self):
        """Test check with different primary keys"""
        df1 = pd.DataFrame({'id': [1, 2, 3], 'name': ['Alice', 'Bob', 'Charlie']})

        df2 = pd.DataFrame({'id': [1, 2, 4], 'name': ['Alice', 'Bob', 'David']})

        stats, details = compare_dataframes(df1, df2, ['id'], 3)

        assert stats.only_source_rows == 1
        assert stats.only_target_rows == 1
        assert stats.comparable_rows == 2
        # Expected: 1 source-only row (50%) + 1 target-only row (50%) out of 2 common rows
        # Final score = 50% * 0.15 + 50% * 0.15 = 15.0%
        expected_score = 50.0 * 0.15 + 50.0 * 0.15
        assert stats.final_diff_score == pytest.approx(expected_score, rel=1e-5)
        assert stats.final_score == pytest.approx(100.0 - expected_score, rel=1e-5)

    def test_compare_dataframes_mostly_disjoint_keys_scores_stay_in_range(self):
        df1 = pd.DataFrame({'id': list(range(100)), 'value': ['s'] * 100})
        df2 = pd.DataFrame({'id': list(range(90, 102)), 'value': ['t'] * 12})

        stats, _ = compare_dataframes(df1, df2, ['id'])

        assert 0.0 <= stats.final_diff_score <= 100.0
        assert 0.0 <= stats.final_score <= 100.0
        assert stats.final_score == pytest.approx(100.0 - stats.final_diff_score)
        assert stats.final_diff_score == pytest.approx(100.0)

    def test_build_check_stats_clamps_when_only_keys_dwarf_comparable_rows(self):
        stats = build_check_stats(
            total_source_rows=1000,
            total_target_rows=10,
            dup_source_rows=0,
            dup_target_rows=0,
            only_source_rows=990,
            only_target_rows=0,
            comparable_rows=10,
            passed_rows=10,
        )
        assert stats.final_diff_score == pytest.approx(100.0)
        assert stats.final_score == pytest.approx(0.0)

    def test_quality_scores_clamp_to_unit_interval(self):
        assert quality_scores(-5) == (0.0, 100.0)
        assert quality_scores(0) == (0.0, 100.0)
        assert quality_scores(40) == (40.0, 60.0)
        assert quality_scores(100) == (100.0, 0.0)
        assert quality_scores(1485) == (100.0, 0.0)

    def test_compare_dataframes_missing_columns(self):
        """Test check with missing key columns"""
        df1 = pd.DataFrame({'id': [1], 'name': ['Alice']})
        df2 = pd.DataFrame({'name': ['Alice']})  # Missing id column

        with pytest.raises(ValueError):
            compare_dataframes(df1, df2, ['id'], 3)

    def test_compound_primary_key_all_different(self):
        """Test compound primary key with completely different keys"""
        df1 = pd.DataFrame(
            {'key1': [1, 2, 3], 'key2': ['X', 'Y', 'Z'], 'value': [10, 20, 30]}
        )

        df2 = pd.DataFrame(
            {'key1': [4, 5, 6], 'key2': ['A', 'B', 'C'], 'value': [40, 50, 60]}
        )

        stats, details = compare_dataframes(df1, df2, ['key1', 'key2'], 3)

        assert stats.only_source_rows == 3
        assert stats.only_target_rows == 3
        assert stats.comparable_rows == 0
        # Expected: 100% mismatch
        assert stats.final_diff_score == pytest.approx(100.0, rel=1e-5)

    def test_compound_primary_key_partial_overlap(self):
        """Test compound primary key with partial overlap and value discrepancies"""
        df1 = pd.DataFrame(
            {
                'id': [1, 1, 2, 3, 4],
                'type': ['A', 'B', 'A', 'A', 'B'],
                'amount': [100.0, 200.0, 300.0, 400.0, 500.0],
                'status': ['active', 'inactive', 'active', 'pending', 'active'],
            }
        )

        df2 = pd.DataFrame(
            {
                'id': [1, 1, 2, 3, 5],
                'type': ['A', 'B', 'A', 'A', 'A'],
                'amount': [100.0, 250.0, 300.0, 450.0, 600.0],
                'status': ['active', 'inactive', 'active', 'completed', 'active'],
            }
        )

        stats, details = compare_dataframes(df1, df2, ['id', 'type'], 3)

        # Verify key statistics
        assert stats.comparable_rows == 4  # (1,A), (1,B), (2,A), (3,A)
        assert stats.only_source_rows == 1  # (4,B)
        assert stats.only_target_rows == 1  # (5,A)

        # Should have discrepancies in values for some common keys
        # Expected: 1 source-only (25%) + 1 target-only (25%) + value mismatches
        assert stats.final_diff_score > 10.0
        assert stats.final_diff_score < 50.0

    def test_edge_case_all_different(self):
        """Test edge case where all records are different (from unittest)"""
        df1 = pd.DataFrame({'id': [1, 2, 3], 'value': ['a', 'b', 'c']})

        df2 = pd.DataFrame({'id': [4, 5, 6], 'value': ['x', 'y', 'z']})

        stats, details = compare_dataframes(df1, df2, ['id'], 3)

        assert stats.only_source_rows == 3
        assert stats.only_target_rows == 3
        assert stats.comparable_rows == 0
        # Expected: 100% mismatch
        assert stats.final_diff_score == pytest.approx(100.0, rel=1e-5)

    def test_edge_case_complete_match(self):
        """Test edge case where everything matches perfectly (from unittest)"""
        df1 = pd.DataFrame({'id': [1, 2, 3], 'value': ['a', 'b', 'c']})

        df2 = df1.copy()

        stats, details = compare_dataframes(df1, df2, ['id'], 3)

        assert stats.final_diff_score == pytest.approx(0.0, rel=1e-5)
        assert stats.passed_rows == 3

    def test_compound_primary_key_with_duplicates(self):
        """Test check with compound primary key and duplicate keys in source data (from unittest)"""
        df1 = pd.DataFrame(
            {
                'id1': [1, 1, 2, 3],
                'id2': ['a', 'a', 'a', 'c'],
                'value': [10, 15, 30, 40],  # Duplicate (1,a) with different values
            }
        )

        df2 = pd.DataFrame(
            {'id1': [1, 2, 3], 'id2': ['a', 'a', 'c'], 'value': [11, 30, 40]}
        )

        stats, details = compare_dataframes(df1, df2, ['id1', 'id2'])

        # With duplicates and value mismatches, score should be > 0
        # Duplicate in source contributes to dup_source_rows_pct
        assert stats.final_diff_score > 0.0
        # Should be significant due to duplicates
        assert stats.final_diff_score > 10.0

    def test_compound_primary_key_complex(self):
        """Test complex scenario with compound primary key and various discrepancies (from unittest)"""
        df1 = pd.DataFrame(
            {
                'user_id': [1, 1, 2, 3, 4],
                'session_id': ['A', 'B', 'A', 'A', 'A'],
                'value1': [100, 200, 300, 400, 500],
                'value2': ['X', 'Y', 'Z', 'W', 'V'],
            }
        )

        df2 = pd.DataFrame(
            {
                'user_id': [1, 2, 3, 4, 5],
                'session_id': ['A', 'A', 'A', 'B', 'A'],
                'value1': [100, 300, 400, 550, 600],
                'value2': ['X', 'Z', 'W', 'V', 'U'],
            }
        )

        stats, details = compare_dataframes(df1, df2, ['user_id', 'session_id'], 3)

        # Verify statistics
        assert stats.total_source_rows == 5
        assert stats.total_target_rows == 5
        assert stats.comparable_rows == 3  # (1,A), (2,A), (3,A)
        assert stats.only_source_rows == 2  # (1,B), (4,A)
        assert stats.only_target_rows == 2  # (4,B), (5,A)
        assert stats.passed_rows == 3  # Only (1,A) has all values matching

        # Expected: 2 source-only (66.67%) + 2 target-only (66.67%) out of 3 common rows
        # No value mismatches in common rows
        assert stats.final_diff_score == pytest.approx(20, rel=1e-5)

    def test_compound_primary_key_perfect_match(self):
        """Test compound primary key with perfect match (from unittest)"""
        df1 = pd.DataFrame(
            {
                'part1': [1, 1, 2, 2],
                'part2': ['A', 'B', 'A', 'B'],
                'data': ['foo', 'bar', 'baz', 'qux'],
            }
        )

        df2 = pd.DataFrame(
            {
                'part1': [1, 1, 2, 2],
                'part2': ['A', 'B', 'A', 'B'],
                'data': ['foo', 'bar', 'baz', 'qux'],
            }
        )

        stats, details = compare_dataframes(df1, df2, ['part1', 'part2'], 3)

        assert stats.final_diff_score == pytest.approx(0.0, rel=1e-5)
        assert stats.passed_rows == 4
        assert stats.comparable_rows == 4

    def test_duplicate_primary_keys_in_target(self):
        """Test handling of duplicate primary keys within target dataframe (from unittest)"""
        df1 = pd.DataFrame({'pk': [1, 2, 3, 4], 'value': ['A', 'C', 'D', 'E']})

        df2 = pd.DataFrame(
            {
                'pk': [1, 1, 2, 3],  # Duplicate PK=1
                'value': ['A', 'B', 'C', 'D'],
            }
        )

        stats, details = compare_dataframes(df1, df2, ['pk'], 3)

        assert stats.only_source_rows == 1
        assert stats.only_target_rows == 0
        assert stats.dup_source_rows == 0
        assert stats.dup_target_rows == 1
        assert stats.comparable_rows == 3

        assert stats.dup_source_rows_pct == 0
        assert stats.dup_target_rows_pct == 25
        assert stats.source_only_rows_pct == pytest.approx(33.33333, rel=1e-3)
        assert stats.target_only_rows_pct == 0

        expected_score = 25.0 * 0.1 + 33.33333 * 0.15
        assert stats.final_diff_score == pytest.approx(expected_score, rel=1e-5)

    def test_duplicate_compound_primary_keys(self):
        """Test handling of duplicate compound primary keys (from unittest)"""
        df1 = pd.DataFrame(
            {
                'key1': [1, 1, 1, 2],
                'key2': ['A', 'A', 'B', 'A'],  # Duplicate (1,A)
                'value': [10, 20, 30, 40],
            }
        )

        df2 = pd.DataFrame(
            {
                'key1': [1, 1, 2, 3],
                'key2': ['A', 'B', 'A', 'A'],
                'value': [10, 30, 40, 50],
            }
        )

        stats, details = compare_dataframes(df1, df2, ['key1', 'key2'], 3)
        assert stats.comparable_rows == 3
        assert stats.dup_source_rows_pct == (1 / 4) * 100
        assert stats.dup_target_rows_pct == 0
        assert stats.passed_rows == 3
        assert stats.only_source_rows == 0
        assert stats.only_target_rows == 1

        # With duplicates and only trg rows mismatches
        expected_score = (1 / 4 * 0.1 + 1 / 3 * 0.15) * 100
        assert stats.final_diff_score == pytest.approx(
            expected_score, rel=1e-5
        )  # Reduced precision


def test_format_report_collection_empty_values():
    assert format_report_collection(None) == ''
    assert format_report_collection(()) == ''
    assert format_report_collection([]) == ''
    assert format_report_collection({1, 2}) == '1, 2'
    assert format_report_collection(['id', 'value']) == 'id, value'


def test_append_report_run_header_includes_primary_key_and_hash_pct():
    lines = []
    append_report_run_header(
        lines,
        'abc123',
        '2026-01-01 00:00:00',
        primary_key=['user_id', 'session_id'],
        hash_pct=5,
    )
    assert 'primary key: user_id, session_id' in lines
    assert 'hash_pct: 5' in lines
    assert all(not line.startswith('hash columns:') for line in lines)


def test_append_report_run_header_includes_hash_columns_for_agg():
    lines = []
    append_report_run_header(
        lines,
        'abc123',
        '2026-01-01 00:00:00',
        hash_columns=['id', 'code'],
        hash_pct=2,
    )
    assert 'hash columns: id, code' in lines
    assert 'hash_pct: 2' in lines
    assert all(not line.startswith('primary key:') for line in lines)


@pytest.fixture
def sample_dataframe():
    """Fixture providing sample dataframe for tests"""
    return pd.DataFrame(
        {
            'id': [1, 2, 3, 4],
            'name': ['Alice', 'Bob', 'Charlie', 'Diana'],
            'score': [85.5, 92.0, 78.5, 95.0],
        }
    )
