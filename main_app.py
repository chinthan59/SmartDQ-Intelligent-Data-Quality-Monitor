import streamlit as st
import pandas as pd
import numpy as np
from io import BytesIO
from services.ingest.ingestion_manager import load_data
import plotly.graph_objects as go
import plotly.express as px
from collections import deque
from datetime import datetime
import time

# Kafka imports (optional)
try:
    from services.ingest.kafka_producer import KafkaDataProducer
    from services.ingest.kafka_stream_consumer import KafkaStreamConsumer
    KAFKA_AVAILABLE = True
except:
    KAFKA_AVAILABLE = False

# Configure page
st.set_page_config(
    page_title="SmartDQ – Data Quality Platform",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS for better UI with modern styling
st.markdown("""
    <style>
        /* Root colors */
        :root {
            --primary: #0066cc;
            --secondary: #00b4d8;
            --success: #00d4aa;
            --warning: #ffa500;
            --danger: #ff4444;
            --dark: #1a1a2e;
            --light: #f8f9fa;
            --card-bg: #ffffff;
        }
        
        /* Main background */
        .main {
            padding: 2rem 3rem;
            background-color: #f5f6fa;
            color: #ffffff;
        }
        
        /* Global text color */
        body, p, span, div, label {
            color: #ffffff !important;
        }
        
        /* Title styling */
        h1 {
            color: #ffffff;
            padding-bottom: 1.5rem;
            border-bottom: 4px solid #0066cc;
            font-size: 2.5rem;
            font-weight: 800;
            letter-spacing: -0.5px;
        }
        
        h2 {
            color: #ffffff;
            margin-top: 2.5rem;
            margin-bottom: 1.5rem;
            font-weight: 700;
            font-size: 1.5rem;
        }
        
        h3 {
            color: #ffffff;
            font-weight: 600;
            margin-top: 1.5rem;
        }
        
        /* Metric cards */
        .metric-card {
            background: linear-gradient(135deg, #ffffff 0%, #f8f9fa 100%);
            padding: 1.5rem;
            border-radius: 12px;
            border: 1px solid #e2e8f0;
            border-left: 4px solid #0066cc;
            margin: 1rem 0;
            box-shadow: 0 2px 8px rgba(0, 102, 204, 0.08);
            transition: all 0.3s ease;
        }
        
        .metric-card:hover {
            box-shadow: 0 4px 16px rgba(0, 102, 204, 0.15);
            transform: translateY(-2px);
        }
        
        /* Status badges */
        .status-pass {
            color: #00d4aa;
            font-weight: 700;
            background-color: #e0f7f4;
            padding: 0.25rem 0.75rem;
            border-radius: 20px;
            display: inline-block;
        }
        
        .status-warn {
            color: #ffa500;
            font-weight: 700;
            background-color: #fff3e0;
            padding: 0.25rem 0.75rem;
            border-radius: 20px;
            display: inline-block;
        }
        
        .status-fail {
            color: #ff4444;
            font-weight: 700;
            background-color: #ffe0e0;
            padding: 0.25rem 0.75rem;
            border-radius: 20px;
            display: inline-block;
        }
        
        /* Sidebar */
        [data-testid="stSidebar"] {
            background: linear-gradient(180deg, #1a1a2e 0%, #16213e 100%);
            padding: 2rem 1rem;
        }
        
        [data-testid="stSidebar"] [data-testid="stMarkdownContainer"] {
            color: #ffffff;
        }
        
        /* Tabs */
        .stTabs [data-baseweb="tab-list"] {
            gap: 2rem;
            background-color: transparent;
            border-bottom: 2px solid #e2e8f0;
        }
        
        .stTabs [data-baseweb="tab"] {
            padding: 1rem 0;
            color: #ffffff;
            font-weight: 600;
            border: none;
        }
        
        .stTabs [aria-selected="true"] {
            color: #ffffff;
            border-bottom: 3px solid #0066cc;
        }
        
        /* Buttons */
        .stButton > button {
            background: linear-gradient(135deg, #0066cc 0%, #0052a3 100%);
            color: white;
            border: none;
            border-radius: 8px;
            padding: 0.75rem 1.5rem;
            font-weight: 600;
            transition: all 0.3s ease;
            box-shadow: 0 4px 12px rgba(0, 102, 204, 0.3);
        }
        
        .stButton > button:hover {
            background: linear-gradient(135deg, #0052a3 0%, #003d7a 100%);
            box-shadow: 0 6px 16px rgba(0, 102, 204, 0.4);
            transform: translateY(-2px);
        }
        
        /* Inputs */
        .stTextInput > div > div > input,
        .stTextArea > div > div > textarea,
        .stSelectbox > div > div > select {
            border: 2px solid #e2e8f0 !important;
            border-radius: 8px !important;
            font-size: 0.95rem !important;
        }
        
        .stTextInput > div > div > input:focus,
        .stTextArea > div > div > textarea:focus {
            border-color: #0066cc !important;
            box-shadow: 0 0 0 3px rgba(0, 102, 204, 0.1) !important;
        }
        
        /* Success/Info messages */
        .stSuccess {
            background-color: #e0f7f4;
            border: 2px solid #00d4aa;
            border-radius: 8px;
            color: #0d6e5c;
        }
        
        .stInfo {
            background-color: #e3f2fd;
            border: 2px solid #00b4d8;
            border-radius: 8px;
            color: #0d47a1;
        }
        
        .stWarning {
            background-color: #fff3e0;
            border: 2px solid #ffa500;
            border-radius: 8px;
            color: #e65100;
        }
        
        /* Dataframe styling */
        .stDataFrame {
            border-radius: 8px;
            box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08);
        }
        
        /* Divider */
        hr {
            border: none;
            height: 2px;
            background: linear-gradient(90deg, transparent, #e2e8f0, transparent);
            margin: 2rem 0;
        }
        
        /* Expander */
        .stExpander {
            border: 2px solid #e2e8f0 !important;
            border-radius: 8px !important;
        }
        
        .streamlit-expanderHeader {
            font-weight: 600 !important;
            color: #1a1a2e !important;
        }
    </style>
""", unsafe_allow_html=True)

# ============================================================
#                 CHART AND VISUALIZATION FUNCTIONS
# ============================================================

def create_dq_gauge(pass_count, total_count):
    """Create a gauge chart for overall data quality score"""
    score = (pass_count / total_count * 100) if total_count > 0 else 0
    
    fig = go.Figure(go.Indicator(
        mode="gauge+delta",
        value=score,
        title={'text': "Overall Data Quality"},
        delta={'reference': 80},
        gauge={
            'axis': {'range': [0, 100]},
            'bar': {'color': "#0066cc"},
            'steps': [
                {'range': [0, 50], 'color': "#ffe0e0"},
                {'range': [50, 80], 'color': "#fff3e0"},
                {'range': [80, 100], 'color': "#e0f7f4"}
            ],
            'threshold': {
                'line': {'color': "red", 'width': 4},
                'thickness': 0.75,
                'value': 90
            }
        }
    ))
    
    fig.update_layout(
        height=200,
        margin=dict(l=50, r=50, t=50, b=50),
        paper_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#ffffff", size=12)
    )
    
    return fig

def create_missing_values_chart(missing_df):
    """Create a bar chart for missing values by column"""
    if missing_df.empty:
        return None
    
    top_missing = missing_df.nlargest(10, "Missing %").reset_index()
    
    fig = px.bar(
        top_missing,
        x="Missing %",
        y="index",
        orientation="h",
        labels={"index": "Column"},
        color="Missing %",
        color_continuous_scale=["#00d4aa", "#ffa500", "#ff4444"],
        hover_data=["Missing Count"]
    )
    
    fig.update_layout(
        height=300,
        xaxis_title="Missing Percentage (%)",
        yaxis_title="",
        margin=dict(l=150, r=50, t=50, b=50),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(240,242,246,0.5)",
        hovermode="closest",
        font=dict(color="#ffffff", size=11)
    )
    
    return fig

def create_duplicates_pie(dup_count, total_rows):
    """Create a pie chart showing duplicates vs unique rows"""
    unique_count = total_rows - dup_count
    
    fig = go.Figure(data=[go.Pie(
        labels=['Unique Rows', 'Duplicate Rows'],
        values=[unique_count, dup_count],
        marker=dict(colors=['#00d4aa', '#ff4444']),
        hole=0.4,
        textinfo='label+percent'
    )])
    
    fig.update_layout(
        height=300,
        paper_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#ffffff", size=12)
    )
    
    return fig

def create_data_types_chart(df):
    """Create a bar chart showing data type distribution"""
    dtype_counts = df.dtypes.value_counts().reset_index()
    dtype_counts.columns = ["Data Type", "Count"]
    dtype_counts["Data Type"] = dtype_counts["Data Type"].astype(str)

    fig = px.bar(
        dtype_counts,
        x="Data Type",
        y="Count",
        color="Count",
        color_continuous_scale="Viridis"
    )

    fig.update_layout(
        height=300,
        xaxis_title="Data Type",
        yaxis_title="Number of Columns",
        margin=dict(l=50, r=50, t=50, b=50),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(240,242,246,0.5)",
        showlegend=False,
        font=dict(color="#ffffff", size=11)
    )

    return fig

def create_outliers_chart(df):
    """Create a chart showing outliers in numeric columns"""
    from sklearn.ensemble import IsolationForest
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    
    if len(numeric_cols) == 0:
        return None
    
    outlier_data = []
    for col in numeric_cols:
        valid_data = df[col].dropna()
        if len(valid_data) > 0:
            iso = IsolationForest(contamination=0.05, random_state=42)
            preds = iso.fit_predict(valid_data.values.reshape(-1, 1))
            outlier_count = (preds == -1).sum()
            outlier_pct = (outlier_count / len(df)) * 100 if len(df) > 0 else 0
            outlier_data.append({"Column": col, "Outlier %": outlier_pct, "Count": outlier_count})
        else:
            outlier_data.append({"Column": col, "Outlier %": 0.0, "Count": 0})
    
    if not outlier_data:
        return None
    
    outlier_df = pd.DataFrame(outlier_data).nlargest(10, "Outlier %")
    
    fig = px.bar(
        outlier_df,
        x="Column",
        y="Outlier %",
        color="Outlier %",
        color_continuous_scale=["#00d4aa", "#ffa500", "#ff4444"],
        hover_data=["Count"]
    )
    
    fig.update_layout(
        height=300,
        xaxis_title="Column",
        yaxis_title="Outlier Percentage (%)",
        margin=dict(l=50, r=50, t=50, b=50),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(240,242,246,0.5)",
        showlegend=False,
        font=dict(color="#ffffff", size=11)
    )
    
    return fig

# ============================================================
#                 DATA QUALITY CHECK FUNCTIONS
# ============================================================

def run_dq_checks(df: pd.DataFrame) -> dict:
    report = {}

    # Missing values
    missing = df.isnull().sum()
    missing_pct = (missing / len(df)) * 100
    report["missing"] = pd.DataFrame({
        "Missing Count": missing,
        "Missing %": missing_pct.round(2)
    })

    # Duplicates — columns with unhashable types (dict/list) are cast to str first
    try:
        report["duplicates"] = df.duplicated().sum()
    except TypeError:
        safe_df = df.apply(lambda col: col.map(lambda x: str(x) if isinstance(x, (dict, list)) else x))
        report["duplicates"] = safe_df.duplicated().sum()

    # Outliers (Isolation Forest ML)
    from sklearn.ensemble import IsolationForest
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    outliers = {}
    for col in numeric_cols:
        valid_data = df[col].dropna()
        if len(valid_data) > 0:
            iso = IsolationForest(contamination=0.05, random_state=42)
            preds = iso.fit_predict(valid_data.values.reshape(-1, 1))
            outliers[col] = (preds == -1).sum()
        else:
            outliers[col] = 0
    report["outliers"] = outliers

    # Constant columns — safely handle unhashable column types
    constant_columns = []
    for c in df.columns:
        try:
            if df[c].nunique() <= 1:
                constant_columns.append(c)
        except TypeError:
            # Column contains dicts/lists — convert to str and retry
            try:
                if df[c].astype(str).nunique() <= 1:
                    constant_columns.append(c)
            except Exception:
                pass
    report["constant_columns"] = constant_columns

    # Type issues
    report["type_issues"] = {
        c: df[c].apply(lambda x: isinstance(x, (dict, list))).sum()
        for c in df.columns
    }

    # Date parsing issues
    report["date_issues"] = {}
    for c in [c for c in df.columns if "date" in c.lower()]:
        report["date_issues"][c] = pd.to_datetime(df[c], errors="coerce").isna().sum()

    return report


def render_dq_checklist(report: dict):
    """Render data quality checks as a clean list"""
    checks = [
        ("Completeness", "🟢 PASS" if report["missing"]["Missing %"].max() == 0 else "🟡 WARNING"),
        ("Uniqueness", "🟢 PASS" if report["duplicates"] == 0 else "🔴 FAIL"),
        ("Outliers", "🟢 PASS" if max(report["outliers"].values(), default=0) == 0 else "🟡 WARNING"),
        ("Constant Columns", "🟢 PASS" if not report["constant_columns"] else "🔴 FAIL"),
        ("Type Validity", "🟢 PASS" if sum(report["type_issues"].values()) == 0 else "🔴 FAIL"),
        ("Date Validity", "🟢 PASS" if sum(report["date_issues"].values()) == 0 else "🟡 WARNING")
    ]
    
    # Display as a clean list
    for check, status in checks:
        col1, col2 = st.columns([3, 1])
        with col1:
            st.markdown(f"<span style='color: #ffffff;'>• **{check}**</span>", unsafe_allow_html=True)
        with col2:
            st.markdown(f"<div style='text-align: right; color: #ffffff;'>{status}</div>", unsafe_allow_html=True)



# ============================================================
#            DATASET CONTEXT (HYBRID SUPPORT)
# ============================================================

def dataset_context(df: pd.DataFrame, dq_report: dict) -> dict:
    return {
        "avg_missing_pct": dq_report["missing"]["Missing %"].mean(),
        "total_rows": len(df),
        "num_numeric_cols": len(df.select_dtypes(include=[np.number]).columns)
    }


# ============================================================
#         HYBRID (GENERIC + DATA-SPECIFIC) EDA RECOMMENDER
# ============================================================

def recommend_eda(df: pd.DataFrame, dq_report: dict) -> pd.DataFrame:
    ctx = dataset_context(df, dq_report)
    recommendations = []

    # ---------- Missing Values (Hybrid) ----------
    for col, row in dq_report["missing"].iterrows():
        if row["Missing %"] > 10:
            severity = "High" if row["Missing %"] > ctx["avg_missing_pct"] else "Medium"
            recommendations.append({
                "Recommendation": f"Check missing values in '{col}'",
                "Why": f"{row['Missing %']}% values are missing (dataset avg: {ctx['avg_missing_pct']:.1f}%)",
                "Impact": "May cause biased analysis or unreliable models if ignored",
                "Priority": severity
            })

    # ---------- Outliers (Hybrid) ----------
    for col, count in dq_report["outliers"].items():
        if count > 0:
            outlier_pct = (count / ctx["total_rows"]) * 100
            severity = "High" if outlier_pct > 2 else "Medium"
            recommendations.append({
                "Recommendation": f"Investigate unusual values in '{col}'",
                "Why": f"{count} values ({outlier_pct:.1f}%) fall outside the normal range",
                "Impact": "Extreme values can distort trends, averages, and predictions",
                "Priority": severity
            })

    # ---------- Numeric Distributions (Generic + Context) ----------
    numeric_cols = df.select_dtypes(include=[np.number]).columns
    if len(numeric_cols) > 0:
        recommendations.append({
            "Recommendation": "Understand distributions of numeric columns",
            "Why": f"{len(numeric_cols)} numeric features detected",
            "Impact": "Helps identify skewness and need for transformations",
            "Priority": "Medium"
        })

    # ---------- Correlation Analysis (Hybrid) ----------
    if len(numeric_cols) >= 3:
        recommendations.append({
            "Recommendation": "Analyze relationships between numeric features",
            "Why": f"Multiple numeric columns ({len(numeric_cols)}) may be correlated",
            "Impact": "Reduces redundancy and multicollinearity risk",
            "Priority": "Medium"
        })

    # ---------- Time-Series Analysis (Hybrid) ----------
    date_cols = [c for c in df.columns if "date" in c.lower()]
    if date_cols:
        recommendations.append({
            "Recommendation": "Explore trends and patterns over time",
            "Why": f"Time-related columns detected: {', '.join(date_cols)}",
            "Impact": "Reveals seasonality, gaps, and potential data drift",
            "Priority": "High"
        })

    return pd.DataFrame(recommendations)


def save_state():
    st.session_state.history.append(st.session_state.clean_df.copy())


# ============================================================
#        DQ + REMEDIATION WITH UNDO SUPPORT
# ============================================================

def render_dq_and_remediation(df: pd.DataFrame, key_prefix=""):

    if "clean_df" not in st.session_state:
        st.session_state.clean_df = df.copy()
    if "history" not in st.session_state:
        st.session_state.history = []

    clean_df = st.session_state.clean_df

    # Create tabs for better organization
    tab1, tab2, tab3, tab4 = st.tabs(["📊 Overview", "🔧 Fix Issues", "📥 Preview & Download", "📈 Recommendations"])
    
    # ========== TAB 1: OVERVIEW ==========
    with tab1:
        dq_report = run_dq_checks(clean_df)

        # ---- Post-remediation revalidation banner ----
        if st.session_state.get("revalidation_done"):
            prev = st.session_state.pop("pre_fix_report", None)
            curr_report = dq_report
            st.success("✅ Revalidation complete — data quality checklist updated below.")
            if prev:
                prev_pass = sum([
                    prev["missing"]["Missing %"].max() == 0,
                    prev["duplicates"] == 0,
                    max(prev["outliers"].values(), default=0) == 0,
                    not prev["constant_columns"],
                    sum(prev["type_issues"].values()) == 0,
                    sum(prev["date_issues"].values()) == 0
                ])
                curr_pass = sum([
                    curr_report["missing"]["Missing %"].max() == 0,
                    curr_report["duplicates"] == 0,
                    max(curr_report["outliers"].values(), default=0) == 0,
                    not curr_report["constant_columns"],
                    sum(curr_report["type_issues"].values()) == 0,
                    sum(curr_report["date_issues"].values()) == 0
                ])
                delta = curr_pass - prev_pass
                delta_color = "#00d4aa" if delta >= 0 else "#ff4444"
                delta_sign = "+" if delta > 0 else ""
                st.markdown(
                    f"<div style='background:rgba(0,212,170,0.1);border:1px solid #00d4aa;"
                    f"border-radius:8px;padding:0.75rem 1.25rem;margin-bottom:1rem;'>"
                    f"<b>Before:</b> {prev_pass}/6 checks passed &nbsp;→&nbsp; "
                    f"<b>After:</b> {curr_pass}/6 checks passed &nbsp;"
                    f"<span style='color:{delta_color};font-weight:700;'>({delta_sign}{delta})</span>"
                    f"</div>",
                    unsafe_allow_html=True
                )
            st.session_state["revalidation_done"] = False

        # Calculate pass/fail counts for gauge
        checks_status = [
            dq_report["missing"]["Missing %"].max() == 0,
            dq_report["duplicates"] == 0,
            max(dq_report["outliers"].values(), default=0) == 0,
            not dq_report["constant_columns"],
            sum(dq_report["type_issues"].values()) == 0,
            sum(dq_report["date_issues"].values()) == 0
        ]
        pass_count = sum(checks_status)

        # Overall Data Quality Gauge and Checklist side by side
        gauge_col, checklist_col = st.columns([1, 1.5])

        with gauge_col:
            st.subheader("📊 Quality Score")
            fig_gauge = create_dq_gauge(pass_count, len(checks_status))
            st.plotly_chart(fig_gauge, width='stretch')

            # Display score below the meter
            score = (pass_count / len(checks_status) * 100) if len(checks_status) > 0 else 0
            st.markdown(f"""
                <div style='text-align: center; margin-top: 1rem;'>
                    <p style='font-size: 1.2rem; color: #ffffff; margin: 0;'>
                        <strong>{score:.1f}%</strong> - {pass_count}/{len(checks_status)} checks passed
                    </p>
                </div>
            """, unsafe_allow_html=True)

        with checklist_col:
            st.subheader("✓ Data Quality Checklist")
            render_dq_checklist(dq_report)

        st.divider()
        
        # Quick statistics
        st.subheader("📈 Dataset Statistics")
        col1, col2, col3, col4 = st.columns(4)
        with col1:
            st.metric("🔢 Total Rows", f"{len(clean_df):,}")
        with col2:
            st.metric("📊 Total Columns", len(clean_df.columns))
        with col3:
            missing_pct = (clean_df.isnull().sum().sum() / (len(clean_df) * len(clean_df.columns))) * 100
            st.metric("⚠️ Missing Data %", f"{missing_pct:.1f}%")
        with col4:
            duplicates_pct = (dq_report["duplicates"] / len(clean_df)) * 100 if len(clean_df) > 0 else 0
            st.metric("🔄 Duplicate Rows %", f"{duplicates_pct:.1f}%")
        
        st.divider()
        
        # Visualization Row 1
        st.subheader("📉 Data Quality Visualizations")
        viz_col1, viz_col2 = st.columns(2)
        
        with viz_col1:
            st.markdown("**Missing Values by Column**")
            fig_missing = create_missing_values_chart(dq_report["missing"])
            if fig_missing:
                st.plotly_chart(fig_missing, width='stretch')
            else:
                st.info("✓ No missing values detected")
        
        with viz_col2:
            st.markdown("**Unique vs Duplicate Rows**")
            fig_dup = create_duplicates_pie(dq_report["duplicates"], len(clean_df))
            st.plotly_chart(fig_dup, width='stretch')
        
        # Visualization Row 2
        viz_col3, viz_col4 = st.columns(2)
        
        with viz_col3:
            st.markdown("**Data Type Distribution**")
            fig_types = create_data_types_chart(clean_df)
            st.plotly_chart(fig_types, width='stretch')
        
        with viz_col4:
            st.markdown("**Outliers Detection**")
            fig_outliers = create_outliers_chart(clean_df)
            if fig_outliers:
                st.plotly_chart(fig_outliers, width='stretch')
            else:
                st.info("✓ No numeric columns to analyze")

    
    # ========== TAB 2: FIX ISSUES ==========
    with tab2:
        col_left, col_right = st.columns([1, 2])
        
        with col_left:
            fix_option = st.selectbox(
                "Select Issue to Fix",
                ["Missing Values", "Duplicates", "Outliers", "Type Validity", "Drop Columns"],
                key=key_prefix + "fix_select"
            )
        
        with col_right:
            if st.button("↩ Undo Last Operation", key=key_prefix + "undo", width='stretch'):
                if st.session_state.history:
                    st.session_state.clean_df = st.session_state.history.pop()
                    st.success("✔ Last operation undone")
                else:
                    st.info("No operations to undo")
        
        st.divider()
        
        dq_report = run_dq_checks(clean_df)
        
        # ---------- MISSING VALUES ----------
        if fix_option == "Missing Values":
            st.subheader("🟡 Fix Missing Values")
            missing_cols = dq_report["missing"][dq_report["missing"]["Missing Count"] > 0].index.tolist()
            
            if missing_cols:
                col1, col2 = st.columns(2)
                with col1:
                    col = st.selectbox("Column", missing_cols, key=key_prefix + "miss_col")
                with col2:
                    method = st.selectbox(
                        "Strategy",
                        ["Mean", "Median", "Mode", "Drop Rows", "Drop Column"],
                        key=key_prefix + "miss_method"
                    )
                
                if st.button("Apply Fix", key=key_prefix + "miss_apply", width='stretch'):
                    save_state()
                    pre_report = run_dq_checks(clean_df)
                    if method == "Mean":
                        clean_df[col] = pd.to_numeric(clean_df[col], errors="coerce")
                        clean_df[col] = clean_df[col].fillna(clean_df[col].mean())
                    elif method == "Median":
                        clean_df[col] = clean_df[col].fillna(clean_df[col].median())
                    elif method == "Mode":
                        clean_df[col] = clean_df[col].fillna(clean_df[col].mode()[0])
                    elif method == "Drop Rows":
                        clean_df = clean_df.dropna(subset=[col])
                    else:
                        clean_df = clean_df.drop(columns=[col])
                    st.session_state.clean_df = clean_df
                    st.session_state["pre_fix_report"] = pre_report
                    st.session_state["revalidation_done"] = True
                    st.success("✔ Missing values fixed — switching to Overview for revalidation...")
                    st.rerun()
            else:
                st.info("✓ No missing values detected!")
        
        # ---------- DUPLICATES ----------
        elif fix_option == "Duplicates":
            st.subheader("🟠 Remove Duplicates")
            dup_count = dq_report["duplicates"]
            if dup_count > 0:
                st.warning(f"Found {dup_count:,} duplicate rows")
                if st.button("Remove All Duplicates", key=key_prefix + "dup_apply", width='stretch'):
                    save_state()
                    pre_report = run_dq_checks(clean_df)
                    clean_df = clean_df.drop_duplicates()
                    st.session_state.clean_df = clean_df
                    st.session_state["pre_fix_report"] = pre_report
                    st.session_state["revalidation_done"] = True
                    st.success("✔ Duplicates removed — switching to Overview for revalidation...")
                    st.rerun()
            else:
                st.info("✓ No duplicate rows detected!")
        
        # ---------- OUTLIERS ----------
        elif fix_option == "Outliers":
            st.subheader("🔴 Outlier Treatment")
            num_cols = clean_df.select_dtypes(include=[np.number]).columns
            if len(num_cols) > 0:
                col = st.selectbox("Numeric Column", num_cols, key=key_prefix + "out_col")
                if st.button("Nullify Outliers (ML Method)", key=key_prefix + "out_apply", width='stretch'):
                    save_state()
                    pre_report = run_dq_checks(clean_df)
                    from sklearn.ensemble import IsolationForest
                    valid_data = clean_df[col].dropna()
                    if len(valid_data) > 0:
                        iso = IsolationForest(contamination=0.05, random_state=42)
                        preds = iso.fit_predict(valid_data.values.reshape(-1, 1))
                        outlier_indices = valid_data.index[preds == -1]
                        clean_df.loc[outlier_indices, col] = np.nan
                    st.session_state.clean_df = clean_df
                    st.session_state["pre_fix_report"] = pre_report
                    st.session_state["revalidation_done"] = True
                    st.success("✔ Outliers neutralized — switching to Overview for revalidation...")
                    st.rerun()
            else:
                st.info("No numeric columns to analyze for outliers")
        
        # ---------- DROP COLUMNS ----------
        elif fix_option == "Drop Columns":
            st.subheader("🟤 Drop Columns")
            drop_cols = st.multiselect("Select columns to drop", clean_df.columns, key=key_prefix + "drop_cols")
            if st.button("Drop Selected Columns", key=key_prefix + "drop_apply", width='stretch') and drop_cols:
                save_state()
                pre_report = run_dq_checks(clean_df)
                clean_df = clean_df.drop(columns=drop_cols)
                st.session_state.clean_df = clean_df
                st.session_state["pre_fix_report"] = pre_report
                st.session_state["revalidation_done"] = True
                st.success("✔ Columns dropped — switching to Overview for revalidation...")
                st.rerun()


        # ---------- TYPE VALIDITY ----------
        elif fix_option == "Type Validity":
            st.subheader("🔵 Type Validity Remediation")
            st.caption(
                "Type validity issues occur when column values do not match their expected datatype. "
                "SmartDQ detects such inconsistencies and remediates them through datatype conversion, "
                "invalid value replacement, formatting standardization, and schema validation. "
                "After remediation, the dataset is revalidated to ensure improved data quality."
            )
            st.divider()

            # Detect columns with type issues (contain dict/list values)
            type_issue_cols = [
                c for c in clean_df.columns
                if dq_report["type_issues"].get(c, 0) > 0
            ]
            # Also detect object columns that might contain mixed types
            mixed_type_cols = []
            for c in clean_df.select_dtypes(include=["object"]).columns:
                sample = clean_df[c].dropna().head(200)
                types_found = set(type(v).__name__ for v in sample)
                if len(types_found) > 1:
                    mixed_type_cols.append((c, types_found))

            all_issue_cols = list(set(type_issue_cols + [c for c, _ in mixed_type_cols]))

            if not all_issue_cols:
                st.success("✅ No type validity issues detected in this dataset.")
            else:
                # Show detected issues
                st.markdown("**🔍 Detected Type Issues:**")
                issue_rows = []
                for c in all_issue_cols:
                    nested_count = dq_report["type_issues"].get(c, 0)
                    mixed_info = next((t for col, t in mixed_type_cols if col == c), None)
                    issue_desc = []
                    if nested_count > 0:
                        issue_desc.append(f"{nested_count} dict/list values")
                    if mixed_info:
                        issue_desc.append(f"Mixed types: {', '.join(mixed_info)}")
                    issue_rows.append({"Column": c, "Issue": " | ".join(issue_desc)})
                st.dataframe(pd.DataFrame(issue_rows), width='stretch')
                st.divider()

                # Remediation controls
                col_a, col_b = st.columns(2)
                with col_a:
                    target_col = st.selectbox(
                        "Select Column to Fix",
                        all_issue_cols,
                        key=key_prefix + "tv_col"
                    )
                with col_b:
                    remediation = st.selectbox(
                        "Remediation Strategy",
                        [
                            "Convert to String",
                            "Convert to Numeric",
                            "Convert to DateTime",
                            "Replace Invalid with NaN",
                            "Flatten Nested (JSON → String)",
                            "Standardize Format (strip/lowercase)",
                        ],
                        key=key_prefix + "tv_method"
                    )

                # Show preview of current column values
                with st.expander(f"Preview of '{target_col}' (first 10 rows)"):
                    st.write(clean_df[target_col].head(10).to_frame())

                if st.button("Apply Remediation", key=key_prefix + "tv_apply", width='stretch'):
                    save_state()
                    col_data = clean_df[target_col]

                    if remediation == "Convert to String":
                        clean_df[target_col] = col_data.apply(
                            lambda x: str(x) if x is not None and not (isinstance(x, float) and np.isnan(x)) else np.nan
                        )
                        msg = f"✔ '{target_col}' converted to string."

                    elif remediation == "Convert to Numeric":
                        clean_df[target_col] = pd.to_numeric(
                            col_data.apply(lambda x: str(x) if isinstance(x, (dict, list)) else x),
                            errors="coerce"
                        )
                        msg = f"✔ '{target_col}' converted to numeric (non-numeric values set to NaN)."

                    elif remediation == "Convert to DateTime":
                        clean_df[target_col] = pd.to_datetime(
                            col_data.apply(lambda x: str(x) if isinstance(x, (dict, list)) else x),
                            errors="coerce"
                        )
                        msg = f"✔ '{target_col}' converted to datetime (unparseable values set to NaT)."

                    elif remediation == "Replace Invalid with NaN":
                        clean_df[target_col] = col_data.apply(
                            lambda x: np.nan if isinstance(x, (dict, list)) else x
                        )
                        msg = f"✔ Dict/list values in '{target_col}' replaced with NaN."

                    elif remediation == "Flatten Nested (JSON → String)":
                        import json
                        def flatten_val(x):
                            if isinstance(x, (dict, list)):
                                try:
                                    return json.dumps(x)
                                except Exception:
                                    return str(x)
                            return x
                        clean_df[target_col] = col_data.apply(flatten_val)
                        msg = f"✔ Nested values in '{target_col}' flattened to JSON strings."

                    elif remediation == "Standardize Format (strip/lowercase)":
                        clean_df[target_col] = col_data.apply(
                            lambda x: str(x).strip().lower()
                            if not isinstance(x, (dict, list)) and x is not None
                            and not (isinstance(x, float) and np.isnan(x))
                            else x
                        )
                        msg = f"✔ '{target_col}' values stripped and lowercased."

                    st.session_state.clean_df = clean_df
                    st.success(msg)

                    # Revalidate — show updated type issues count
                    revalidated = run_dq_checks(clean_df)
                    remaining = revalidated["type_issues"].get(target_col, 0)
                    if remaining == 0:
                        st.success(f"✅ Revalidation passed: no remaining type issues in '{target_col}'.")
                    else:
                        st.warning(f"⚠️ Revalidation: {remaining} type issue(s) still remain in '{target_col}'.")
                    st.rerun()

    
    # ========== TAB 3: PREVIEW & DOWNLOAD ==========
    with tab3:
        st.subheader("Dataset Preview")
        st.dataframe(st.session_state.clean_df.head(20), width='stretch')
        
        st.divider()
        st.subheader("Download Cleaned Dataset")
        
        col1, col2, col3 = st.columns(3)
        with col1:
            fmt = st.selectbox("Format", ["CSV", "JSON", "Parquet"], key=key_prefix + "fmt")
        
        if fmt == "CSV":
            data = st.session_state.clean_df.to_csv(index=False).encode()
            name, mime = "cleaned.csv", "text/csv"
        elif fmt == "JSON":
            data = st.session_state.clean_df.to_json(orient="records").encode()
            name, mime = "cleaned.json", "application/json"
        else:
            buf = BytesIO()
            st.session_state.clean_df.to_parquet(buf)
            data = buf.getvalue()
            name, mime = "cleaned.parquet", "application/octet-stream"
        
        st.download_button(
            "📥 Download", data, name, mime, key=key_prefix + "dl", width='stretch'
        )
    
    # ========== TAB 4: RECOMMENDATIONS ==========
    with tab4:
        st.subheader("Recommended EDA Actions")
        st.caption(
            "These suggestions combine general EDA best practices with dataset-specific "
            "context derived from detected data quality signals."
        )
        
        dq_report = run_dq_checks(clean_df)
        eda_df = recommend_eda(clean_df, dq_report)
        if not eda_df.empty:
            priority_map = {"High": 1, "Medium": 2, "Low": 3}
            eda_df["Priority Rank"] = eda_df["Priority"].map(priority_map)
            eda_df = eda_df.sort_values("Priority Rank").drop(columns=["Priority Rank"])
            
            for p in ["High", "Medium", "Low"]:
                subset = eda_df[eda_df["Priority"] == p]
                if not subset.empty:
                    with st.expander(f"🔹 {p} Priority ({len(subset)} items)", expanded=(p=="High")):
                        st.dataframe(subset.drop(columns=["Priority"]), width='stretch')
        else:
            st.success("✅ No critical EDA recommendations. Dataset quality looks good!")



# ============================================================
#                     STREAMLIT MAIN APP
# ============================================================

# Header section
st.title("📊 SmartDQ – Intelligent Data Quality Platform")
st.markdown("*Transform raw data into clean, actionable insights*")
st.divider()

# Initialize session state for stream mode
if 'stream_running' not in st.session_state:
    st.session_state.stream_running = False
if 'stream_metrics' not in st.session_state:
    st.session_state.stream_metrics = deque(maxlen=100)
if 'stream_records' not in st.session_state:
    st.session_state.stream_records = 0
if 'kafka_consumer' not in st.session_state:
    st.session_state.kafka_consumer = None
if 'last_10_records' not in st.session_state:
    st.session_state.last_10_records = deque(maxlen=10)

# Initialize mode in session state
if 'selected_mode' not in st.session_state:
    st.session_state.selected_mode = "📦 Batch"

# Mode selector with big buttons
st.markdown("#### Select Processing Mode")
col1, col2 = st.columns(2, gap="large")

with col1:
    if st.button(
        "📦 Batch Processing\n\nUpload & analyze files locally",
        width='stretch',
        key="batch_btn",
        help="Upload CSV, Excel, JSON, Parquet files or connect to SQL/MongoDB/URL sources"
    ):
        st.session_state.selected_mode = "📦 Batch"

with col2:
    if st.button(
        "🔄 Stream Processing\n\nReal-time Kafka monitoring",
        width='stretch',
        key="stream_btn",
        help="Connect to Kafka topics for real-time data quality monitoring"
    ):
        st.session_state.selected_mode = "🔄 Stream"

mode = st.session_state.selected_mode

# Display mode description
if mode == "🔄 Stream":
    st.info("⚡ Real-time data quality monitoring via Kafka", icon="⚡")
else:
    st.info("📊 Batch file analysis and quality checks", icon="📊")

st.divider()

# BATCH PROCESSING MODE
if mode == "📦 Batch":
    # Sidebar
    with st.sidebar:
        st.header("📂 Data Source")
        st.markdown("Select your data source and upload or connect to it")
    
    source = st.radio(
        "Choose Format",
        ["CSV", "Excel", "JSON", "Parquet", "SQL", "MongoDB", "URL"],
        label_visibility="collapsed"
    )

    # Clear persisted df when user switches source type
    if st.session_state.get("last_source") != source:
        st.session_state.pop("loaded_df", None)
        st.session_state.pop("clean_df", None)
        st.session_state.pop("history", None)
        st.session_state["last_source"] = source

    df = st.session_state.get("loaded_df", None)

    if source in ["CSV", "Excel", "JSON", "Parquet"]:
        st.sidebar.markdown("---")
        uploaded = st.sidebar.file_uploader("Upload file", label_visibility="collapsed")
        if uploaded:
            # Build a fingerprint so we only reload when the file actually changes
            file_id = f"{uploaded.name}_{uploaded.size}"
            if st.session_state.get("loaded_file_id") != file_id:
                with st.spinner("Loading data..."):
                    try:
                        result = load_data(uploaded)
                        if isinstance(result, str):
                            st.error(f"❌ Invalid file format: {result}")
                            df = None
                            st.session_state.pop("loaded_df", None)
                            st.session_state.pop("loaded_file_id", None)
                        else:
                            df = result
                            st.session_state["loaded_df"] = df
                            st.session_state["loaded_file_id"] = file_id
                            st.session_state.pop("clean_df", None)
                            st.session_state.pop("history", None)
                    except Exception as e:
                        st.error(f"❌ Failed to parse file: {e}")
                        df = None
                        st.session_state.pop("loaded_df", None)
                        st.session_state.pop("loaded_file_id", None)
        if df is not None and isinstance(df, pd.DataFrame):
            st.success(f"✓ Loaded {len(df):,} rows × {len(df.columns)} columns")
            st.divider()
            render_dq_and_remediation(df, key_prefix="file_")


    elif source == "URL":
        st.sidebar.markdown("---")
        url = st.sidebar.text_input("Enter URL", placeholder="https://example.com/data.csv")
        if st.sidebar.button("Fetch Data", key="url_fetch", width='stretch'):
            with st.spinner("Fetching data..."):
                try:
                    df = load_data(url)
                    st.session_state["loaded_df"] = df
                    st.session_state.pop("clean_df", None)
                    st.session_state.pop("history", None)
                except Exception as e:
                    st.error(f"❌ Failed to fetch URL: {e}")
        if df is not None:
            st.success(f"✓ Loaded {len(df):,} rows × {len(df.columns)} columns")
            st.divider()
            render_dq_and_remediation(df, key_prefix="url_")

    elif source == "SQL":
        st.sidebar.markdown("---")
        st.sidebar.subheader("🔌 SQL Database")

        # Use separate fields so special characters (e.g. @ in password) are
        # safely URL-encoded — avoids the common "host parsed as user@host" bug.
        db_dialect = st.sidebar.selectbox(
            "Database Type",
            ["MySQL", "PostgreSQL", "SQLite"],
            key="sql_dialect"
        )

        if db_dialect == "SQLite":
            sqlite_path = st.sidebar.text_input(
                "SQLite file path",
                placeholder="C:/path/to/database.db",
                key="sql_sqlite_path"
            )
            final_uri = f"sqlite:///{sqlite_path}" if sqlite_path.strip() else ""
        else:
            col_h, col_p = st.sidebar.columns([2, 1])
            with col_h:
                db_host = st.sidebar.text_input("Host", value="localhost", key="sql_host")
            with col_p:
                db_port = st.sidebar.text_input(
                    "Port", value="3306" if db_dialect == "MySQL" else "5432", key="sql_port"
                )
            db_user = st.sidebar.text_input("Username", key="sql_user")
            db_pass = st.sidebar.text_input("Password", type="password", key="sql_pass")
            db_name = st.sidebar.text_input("Database Name", key="sql_dbname")

            if db_dialect == "MySQL":
                driver = "mysql+pymysql"
            else:
                driver = "postgresql"

            # URL-encode credentials to safely handle special chars like @ in passwords
            from urllib.parse import quote_plus
            safe_user = quote_plus(db_user) if db_user else ""
            safe_pass = quote_plus(db_pass) if db_pass else ""
            final_uri = (
                f"{driver}://{safe_user}:{safe_pass}@{db_host}:{db_port}/{db_name}"
                if all([db_user, db_host, db_port, db_name]) else ""
            )

        query = st.sidebar.text_area(
            "SQL Query",
            placeholder="SELECT * FROM table_name LIMIT 1000",
            key="sql_query"
        )

        if st.sidebar.button("Fetch Data", key="sql_fetch", width='stretch'):
            if not final_uri:
                st.error("❌ Please fill in all connection fields.")
            elif not query.strip():
                st.error("❌ Please enter a SQL query.")
            else:
                try:
                    with st.spinner("Connecting and fetching data..."):
                        df = load_data(
                            None,
                            type="sql",
                            uri=final_uri,
                            query=query
                        )
                        st.session_state["loaded_df"] = df
                        st.session_state.pop("clean_df", None)
                        st.session_state.pop("history", None)
                except Exception as e:
                    err_msg = str(e)
                    if "Can't connect" in err_msg or "getaddrinfo failed" in err_msg:
                        st.error(
                            "❌ **Cannot connect to database.**\n\n"
                            "Check that:\n"
                            "- The host and port are correct\n"
                            "- The database server is running and reachable\n"
                            "- Your connection string follows the format: "
                            "`mysql+pymysql://user:password@host:3306/dbname`\n\n"
                            f"*Details: {err_msg}*"
                        )
                    elif "Access denied" in err_msg:
                        st.error(
                            "❌ **Access denied.** Check your username and password."
                        )
                    elif "Unknown database" in err_msg:
                        st.error(
                            "❌ **Database not found.** Check the database name in your connection string."
                        )
                    else:
                        st.error(f"❌ **Connection failed:** {err_msg}")
        if df is not None:
            st.success(f"✓ Loaded {len(df):,} rows × {len(df.columns)} columns")
            st.divider()
            render_dq_and_remediation(df, key_prefix="sql_")

    elif source == "MongoDB":
        st.sidebar.markdown("---")
        st.sidebar.subheader("🍃 MongoDB")

        uri = st.sidebar.text_input(
            "MongoDB URI",
            placeholder="mongodb://localhost:27017",
            key="mongo_uri"
        )
        db_name = st.sidebar.text_input(
            "Database Name",
            placeholder="mydb",
            key="mongo_db"
        )
        collection = st.sidebar.text_input(
            "Collection Name",
            placeholder="mycollection",
            key="mongo_collection"
        )

        if st.sidebar.button("Fetch Data", key="mongo_fetch", width='stretch'):
            if not uri.strip():
                st.error("❌ Please enter a MongoDB URI.")
            elif not db_name.strip():
                st.error("❌ Please enter a database name.")
            elif not collection.strip():
                st.error("❌ Please enter a collection name.")
            else:
                try:
                    with st.spinner("Connecting to MongoDB..."):
                        df = load_data(
                            None,
                            type="mongo",
                            uri=uri,
                            db=db_name,
                            collection=collection
                        )
                        st.session_state["loaded_df"] = df
                        st.session_state.pop("clean_df", None)
                        st.session_state.pop("history", None)
                except Exception as e:
                    err_msg = str(e)
                    if "ServerSelectionTimeoutError" in err_msg or "Connection refused" in err_msg:
                        st.error(
                            "❌ **Cannot connect to MongoDB.**\n\n"
                            "Check that:\n"
                            "- MongoDB is running (`mongod` service is active)\n"
                            "- The URI is correct (e.g. `mongodb://localhost:27017`)\n\n"
                            f"*Details: {err_msg}*"
                        )
                    elif "Authentication failed" in err_msg:
                        st.error("❌ **Authentication failed.** Check your MongoDB username and password.")
                    elif "not found" in err_msg.lower():
                        st.error("❌ **Database or collection not found.** Check the names and try again.")
                    else:
                        st.error(f"❌ **MongoDB error:** {err_msg}")
        if df is not None:
            st.success(f"✓ Loaded {len(df):,} rows × {len(df.columns)} columns")
            st.divider()
            render_dq_and_remediation(df, key_prefix="mongo_")

    # Footer
    if df is None:
        st.info("👈 Select a data source from the sidebar to get started")

# STREAM PROCESSING MODE
elif mode == "🔄 Stream":
    if not KAFKA_AVAILABLE:
        st.error("❌ Kafka components not available. Please ensure kafka-python is installed.")
        st.info("Run: `pip install kafka-python` in your terminal")
    else:
        with st.sidebar:
            st.header("⚙️ Kafka Configuration")
            st.markdown("Configure your Kafka connection")
            
            kafka_host = st.text_input("Kafka Host", value="localhost")
            kafka_port = st.text_input("Kafka Port", value="9092")
            kafka_topic = st.text_input("Topic Name", value="smartdq_stream")
            
            st.divider()
            
            st.subheader("Stream Settings")
            batch_size = st.slider("Batch Size (records)", min_value=10, max_value=500, value=50, step=10)
            batch_timeout = st.slider("Batch Timeout (sec)", min_value=1, max_value=30, value=10, step=1)
        
        # Stream Control
        st.subheader("Stream Processing Control")
        
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            if st.button("▶️ Start Stream", width='stretch', key="start_stream_btn"):
                try:
                    kafka_bootstrap = f"{kafka_host}:{kafka_port}"
                    st.session_state.kafka_consumer = KafkaStreamConsumer(
                        bootstrap_servers=kafka_bootstrap,
                        topic=kafka_topic,
                        batch_size=batch_size,
                        batch_timeout_seconds=batch_timeout
                    )
                    st.session_state.stream_running = True
                    st.success("✓ Stream connected!")
                except Exception as e:
                    st.error(f"Failed to connect: {str(e)}")
                    st.session_state.stream_running = False
        
        with col2:
            if st.button("⏸️ Pause Stream", width='stretch', key="pause_stream_btn"):
                st.session_state.stream_running = False
                st.info("⏸️ Stream paused")
        
        with col3:
            if st.button("🔄 Reset", width='stretch', key="reset_stream_btn"):
                st.session_state.stream_metrics.clear()
                st.session_state.stream_records = 0
                st.success("✓ Metrics reset")
        
        with col4:
            if st.button("⏹️ Stop Stream", width='stretch', key="stop_stream_btn"):
                if st.session_state.kafka_consumer:
                    st.session_state.kafka_consumer.close()
                    st.session_state.kafka_consumer = None
                st.session_state.stream_running = False
                st.info("✓ Stream stopped")
        
        st.divider()
        
        # Stream Status
        col1, col2, col3 = st.columns(3)
        
        with col1:
            status = "🟢 RUNNING" if st.session_state.stream_running else "🔴 STOPPED"
            st.metric("Stream Status", status)
        
        with col2:
            st.metric("Records Processed", st.session_state.stream_records)
        
        with col3:
            if st.session_state.kafka_consumer and st.session_state.stream_running:
                try:
                    lag = st.session_state.kafka_consumer.get_consumer_lag()
                    st.metric("Consumer Lag (ms)", lag)
                except:
                    st.metric("Consumer Lag", "N/A")
        
        st.divider()
        
        # Stream Processing - Continuous Fetch
        if st.session_state.stream_running and st.session_state.kafka_consumer:
            st.subheader("📊 Real-Time Streaming")
            
            # Create placeholder containers
            metrics_placeholder = st.empty()
            recent_records_placeholder = st.empty()
            chart_placeholder = st.empty()
            
            # Auto-refresh indicator
            col1, col2 = st.columns([3, 1])
            with col2:
                st.caption("🔄 Auto-refreshing...")
            
            # Continuous data fetching loop
            for i in range(10):  # Fetch multiple times per session
                if not st.session_state.stream_running:
                    break
                    
                try:
                    # Fetch batch
                    batch_df = st.session_state.kafka_consumer.consume_batch(
                        timeout_ms=2000
                    )
                    
                    if batch_df is not None and len(batch_df) > 0:
                        # Add records to last_10_records
                        for _, row in batch_df.iterrows():
                            st.session_state.last_10_records.append(row.to_dict())
                        
                        st.session_state.stream_records += len(batch_df)
                        
                        # Run full DQ checks on the batch
                        dq_report = run_dq_checks(batch_df)
                        
                        # Extract metrics
                        completeness = (1 - batch_df.isnull().sum().sum() / (len(batch_df) * len(batch_df.columns))) * 100
                        duplicates = dq_report["duplicates"]
                        outliers_total = sum(dq_report["outliers"].values()) if dq_report["outliers"] else 0
                        constant_cols = len(dq_report["constant_columns"])
                        type_issues = sum(dq_report["type_issues"].values())
                        date_issues = sum(dq_report["date_issues"].values())
                        
                        metrics_info = {
                            'timestamp': datetime.now(),
                            'records': len(batch_df),
                            'completeness': completeness,
                            'duplicates': duplicates,
                            'outliers': outliers_total,
                            'constant_cols': constant_cols,
                            'type_issues': type_issues,
                            'date_issues': date_issues
                        }
                        st.session_state.stream_metrics.append(metrics_info)
                    
                    # Display metrics
                    with metrics_placeholder.container():
                        col1, col2, col3, col4, col5, col6 = st.columns(6)
                        with col1:
                            st.metric("Total Records", st.session_state.stream_records)
                        with col2:
                            st.metric("Completeness", f"{completeness:.1f}%" if batch_df is not None else "N/A")
                        with col3:
                            st.metric("Duplicates", duplicates if batch_df is not None else 0)
                        with col4:
                            st.metric("Outliers", outliers_total if batch_df is not None else 0)
                        with col5:
                            st.metric("Type Issues", type_issues if batch_df is not None else 0)
                        with col6:
                            st.metric("Date Issues", date_issues if batch_df is not None else 0)
                    
                    # Display last 10 records
                    with recent_records_placeholder.container():
                        st.subheader("📋 Last 10 Records")
                        if st.session_state.last_10_records:
                            records_df = pd.DataFrame(list(st.session_state.last_10_records))
                            st.dataframe(records_df, width='stretch', height=300)
                        else:
                            st.info("⏳ No records yet...")
                    
                    # Trend chart
                    if len(st.session_state.stream_metrics) > 1:
                        with chart_placeholder.container():
                            metrics_list = list(st.session_state.stream_metrics)
                            metrics_df = pd.DataFrame(metrics_list)
                            metrics_df['timestamp'] = pd.to_datetime(metrics_df['timestamp'])
                            
                            # Create multi-metric trend chart
                            fig = go.Figure()
                            
                            # Add traces for each metric
                            fig.add_trace(go.Scatter(
                                x=metrics_df['timestamp'],
                                y=metrics_df['completeness'],
                                name='Completeness',
                                mode='lines+markers',
                                yaxis='y1'
                            ))
                            
                            fig.add_trace(go.Scatter(
                                x=metrics_df['timestamp'],
                                y=metrics_df['duplicates'],
                                name='Duplicates',
                                mode='lines+markers',
                                yaxis='y2'
                            ))
                            
                            fig.add_trace(go.Scatter(
                                x=metrics_df['timestamp'],
                                y=metrics_df['outliers'],
                                name='Outliers',
                                mode='lines+markers',
                                yaxis='y2'
                            ))
                            
                            fig.update_layout(
                                title="📈 Data Quality Metrics Trend",
                                hovermode='x unified',
                                yaxis=dict(title='Completeness (%)', range=[0, 100]),
                                yaxis2=dict(title='Count', side='right', overlaying='y'),
                                height=300,
                                margin=dict(l=50, r=100, t=50, b=50),
                                paper_bgcolor="rgba(0,0,0,0)",
                                plot_bgcolor="rgba(240,242,246,0.5)",
                                font=dict(color="#ffffff")
                            )
                            
                            st.plotly_chart(fig, use_container_width=True)
                    
                    # Small delay before next fetch
                    time.sleep(15)
                    
                    # Trigger rerun for continuous updates
                    st.rerun()
                    
                except Exception as e:
                    st.warning(f"Stream processing paused: {str(e)}")
                    st.session_state.stream_running = False
                    break
        
        elif st.session_state.stream_running and not st.session_state.kafka_consumer:
            st.warning("⚠️ Kafka consumer not initialized")
        
        elif not st.session_state.stream_running:
            # Display last 10 records buffer even when stopped
            if st.session_state.last_10_records:
                st.subheader("📋 Last 10 Records (Stream Stopped)")
                records_df = pd.DataFrame(list(st.session_state.last_10_records))
                st.dataframe(records_df, width='stretch')
            else:
                st.info("👈 Click **▶️ Start Stream** to begin monitoring")



