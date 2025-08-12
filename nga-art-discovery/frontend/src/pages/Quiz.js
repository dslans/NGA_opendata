import React, { useState, useEffect } from 'react';
import { useNavigate } from 'react-router-dom';
import styled from 'styled-components';
import axios from 'axios';

const Container = styled.div`
  max-width: 800px;
  margin: 0 auto;
  padding: ${props => props.theme.spacing['2xl']} ${props => props.theme.spacing.md};
`;

const QuizCard = styled.div`
  background: white;
  border-radius: ${props => props.theme.borderRadius.lg};
  box-shadow: ${props => props.theme.shadows.lg};
  padding: ${props => props.theme.spacing['2xl']};
  margin-bottom: ${props => props.theme.spacing['2xl']};
`;

const Title = styled.h1`
  font-size: 2rem;
  font-weight: 700;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.lg};
  text-align: center;
`;

const Question = styled.h2`
  font-size: 1.5rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing['2xl']};
  text-align: center;
`;

const ArtworkGrid = styled.div`
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
  gap: ${props => props.theme.spacing.lg};
  margin-bottom: ${props => props.theme.spacing['2xl']};
`;

const ArtworkOption = styled.div`
  cursor: pointer;
  border-radius: ${props => props.theme.borderRadius.lg};
  overflow: hidden;
  transition: all 0.2s ease;
  border: 3px solid transparent;
  
  ${props => props.selected && `
    border-color: ${props.theme.colors.primary};
    box-shadow: ${props.theme.shadows.lg};
  `}
  
  &:hover {
    transform: translateY(-4px);
    box-shadow: ${props => props.theme.shadows.xl};
  }
`;

const ArtworkImage = styled.img`
  width: 100%;
  height: 200px;
  object-fit: cover;
`;

const ArtworkInfo = styled.div`
  padding: ${props => props.theme.spacing.md};
  background: white;
`;

const ArtworkTitle = styled.h3`
  font-size: 1rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.xs};
`;

const ArtworkArtist = styled.p`
  font-size: 0.875rem;
  color: ${props => props.theme.colors.textMuted};
`;

const ProgressBar = styled.div`
  width: 100%;
  height: 8px;
  background: ${props => props.theme.colors.gray200};
  border-radius: ${props => props.theme.borderRadius.full};
  margin-bottom: ${props => props.theme.spacing.lg};
  overflow: hidden;
`;

const ProgressFill = styled.div`
  height: 100%;
  background: ${props => props.theme.colors.primary};
  width: ${props => props.progress}%;
  transition: width 0.3s ease;
`;

const ButtonContainer = styled.div`
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-top: ${props => props.theme.spacing['2xl']};
`;

const Button = styled.button`
  background: ${props => props.primary ? props.theme.colors.primary : props.theme.colors.gray300};
  color: ${props => props.primary ? 'white' : props.theme.colors.text};
  border: none;
  padding: ${props => props.theme.spacing.md} ${props => props.theme.spacing.xl};
  border-radius: ${props => props.theme.borderRadius.lg};
  font-weight: 600;
  cursor: pointer;
  transition: all 0.2s ease;
  
  &:disabled {
    opacity: 0.5;
    cursor: not-allowed;
  }
  
  &:hover:not(:disabled) {
    background: ${props => props.primary ? props.theme.colors.primaryDark : props.theme.colors.gray400};
  }
`;

const LoadingSpinner = styled.div`
  display: flex;
  justify-content: center;
  align-items: center;
  height: 200px;
  font-size: 1.5rem;
  color: ${props => props.theme.colors.textMuted};
`;

const ErrorMessage = styled.div`
  background: ${props => props.theme.colors.error};
  color: white;
  padding: ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.md};
  margin-bottom: ${props => props.theme.spacing.lg};
  text-align: center;
`;

const API_BASE_URL = process.env.REACT_APP_API_BASE_URL || 'http://localhost:8000';

const Quiz = () => {
  const navigate = useNavigate();
  const [sessionId, setSessionId] = useState(null);
  const [currentQuestion, setCurrentQuestion] = useState(null);
  const [selectedArtwork, setSelectedArtwork] = useState(null);
  const [questionIndex, setQuestionIndex] = useState(0);
  const [totalQuestions] = useState(10); // We'll make this configurable later
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  useEffect(() => {
    startQuizSession();
  }, []);

  const startQuizSession = async () => {
    try {
      setLoading(true);
      const response = await axios.post(`${API_BASE_URL}/quiz/start`);
      setSessionId(response.data.session_id);
      await loadNextQuestion(response.data.session_id);
    } catch (error) {
      console.error('Error starting quiz session:', error);
      setError('Failed to start quiz session. Please try again.');
    } finally {
      setLoading(false);
    }
  };

  const loadNextQuestion = async (currentSessionId) => {
    try {
      setLoading(true);
      const response = await axios.get(`${API_BASE_URL}/quiz/pair/${currentSessionId || sessionId}`);
      setCurrentQuestion(response.data);
      setSelectedArtwork(null);
    } catch (error) {
      console.error('Error loading question:', error);
      setError('Failed to load question. Please try again.');
    } finally {
      setLoading(false);
    }
  };

  const handleArtworkSelect = (artwork) => {
    setSelectedArtwork(artwork.artwork_id);
  };

  const handleNext = async () => {
    if (!selectedArtwork || !sessionId) return;

    try {
      setLoading(true);
      await axios.post(`${API_BASE_URL}/quiz/preference`, {
        session_id: sessionId,
        artwork_id: selectedArtwork,
        preference_type: 'preferred'
      });

      if (questionIndex + 1 >= totalQuestions) {
        // Quiz complete, navigate to profile
        navigate(`/profile/${sessionId}`);
      } else {
        setQuestionIndex(prev => prev + 1);
        await loadNextQuestion();
      }
    } catch (error) {
      console.error('Error saving preference:', error);
      setError('Failed to save your preference. Please try again.');
    } finally {
      setLoading(false);
    }
  };

  if (error) {
    return (
      <Container>
        <QuizCard>
          <ErrorMessage>{error}</ErrorMessage>
          <div style={{ textAlign: 'center' }}>
            <Button primary onClick={() => window.location.reload()}>
              Try Again
            </Button>
          </div>
        </QuizCard>
      </Container>
    );
  }

  if (loading && !currentQuestion) {
    return (
      <Container>
        <QuizCard>
          <LoadingSpinner>Loading your personalized quiz...</LoadingSpinner>
        </QuizCard>
      </Container>
    );
  }

  return (
    <Container>
      <QuizCard>
        <Title>Art Preference Quiz</Title>
        <ProgressBar>
          <ProgressFill progress={(questionIndex + 1) / totalQuestions * 100} />
        </ProgressBar>
        
        {currentQuestion && (
          <>
            <Question>{currentQuestion.question || 'Which artwork do you prefer?'}</Question>
            <ArtworkGrid>
              {currentQuestion.artworks.map((artwork) => (
                <ArtworkOption
                  key={artwork.artwork_id}
                  selected={selectedArtwork === artwork.artwork_id}
                  onClick={() => handleArtworkSelect(artwork)}
                >
                  <ArtworkImage 
                    src={artwork.image_url || '/api/placeholder/250/200'} 
                    alt={artwork.title}
                  />
                  <ArtworkInfo>
                    <ArtworkTitle>{artwork.title}</ArtworkTitle>
                    <ArtworkArtist>{artwork.artist || 'Unknown Artist'}</ArtworkArtist>
                  </ArtworkInfo>
                </ArtworkOption>
              ))}
            </ArtworkGrid>
            
            <ButtonContainer>
              <div>Question {questionIndex + 1} of {totalQuestions}</div>
              <Button 
                primary 
                onClick={handleNext}
                disabled={!selectedArtwork || loading}
              >
                {loading ? 'Saving...' : questionIndex + 1 >= totalQuestions ? 'Finish Quiz' : 'Next Question'}
              </Button>
            </ButtonContainer>
          </>
        )}
      </QuizCard>
    </Container>
  );
};

export default Quiz;
